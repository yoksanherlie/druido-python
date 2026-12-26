from __future__ import annotations

import builtins
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from typing import IO, Any, TypeVar, cast
from urllib.parse import quote

import httpx

from ._config import (
    DEFAULT_CREATE_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_RETRIES,
    resolve_config,
)
from ._errors import (
    CommandExitError,
    DruidoError,
    InvalidArgumentError,
    SandboxNotFoundError,
    StreamError,
    VolumeNotFoundError,
    error_from_envelope,
)
from ._http import (
    SyncHttpClient,
    parse_sse_error,
    parse_sse_exit,
    parse_sse_migrated,
    parse_sse_output,
    parse_sse_retry,
    resolve_call_timeout,
)
from ._models import (
    DEFAULT_COMMAND_SHELL,
    CommandShell,
    ExecMigratedEvent,
    ExecResult,
    ExecRetryEvent,
    GroupByDimension,
    HealthStatus,
    MigrateResult,
    MountRequest,
    MountRequestDict,
    NetworkOptions,
    NetworkOptionsDict,
    PortabilityPolicy,
    PortabilityPolicyDict,
    ProvidersResponse,
    RecoverResult,
    RoutingInfo,
    RoutingOptions,
    RoutingOptionsDict,
    RoutingStrategy,
    SandboxInfo,
    SandboxState,
    StatsReport,
    Volume,
    VolumeCheckpoint,
    VolumeFileEntry,
    VolumeState,
)
from ._parse import (
    build_create_sandbox_body,
    build_create_volume_body,
    build_exec_body,
    build_migrate_sandbox_body,
    build_recover_sandbox_body,
    coerce_mounts,
    coerce_network,
    coerce_portability,
    coerce_routing,
    format_rfc3339,
    opt_int,
    parse_exec_result,
    parse_health_status,
    parse_migrate_result,
    parse_providers_response,
    parse_recover_result,
    parse_routing_info,
    parse_sandbox_info,
    parse_stats_report,
    parse_volume,
    parse_volume_checkpoint,
    parse_volume_file_entry,
    seconds_to_timeout_s,
    validate_checkpoint_name,
    validate_limit,
    validate_volume_state,
    validate_window_s,
)
from ._sse import SSEParser

DEFAULT_COMMAND_TIMEOUT_S = 60.0
_SSE_KEEPALIVE_READ_FLOOR_S = 45.0

_T = TypeVar("_T")

SyncUploadData = str | bytes | bytearray | memoryview | IO[bytes] | IO[str] | Iterable[bytes]
SyncOutputCallback = Callable[[str], Any]
SyncMigratedCallback = Callable[[ExecMigratedEvent], Any]
SyncRetryCallback = Callable[[ExecRetryEvent], Any]


class _CallbackFailure(Exception):
    def __init__(self, inner: BaseException) -> None:
        self.inner = inner


def _sandbox_path(sandbox_id: str) -> str:
    return f"/v1/sandboxes/{quote(sandbox_id, safe='')}"


def _volume_path(volume_id: str) -> str:
    return f"/v1/volumes/{quote(volume_id, safe='')}"


def _check_path(path: str) -> None:
    if not isinstance(path, str) or not path:
        raise InvalidArgumentError("path must be a non-empty string", code="invalid_argument")


def _to_sync_content(data: SyncUploadData) -> bytes | Iterable[bytes]:
    if isinstance(data, str):
        return data.encode("utf-8")
    if isinstance(data, bytes):
        return data
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    read_fn = getattr(data, "read", None)
    if callable(read_fn):
        raw = read_fn()
        if isinstance(raw, str):
            return raw.encode("utf-8")
        if isinstance(raw, (bytes, bytearray, memoryview)):
            return bytes(raw)
        raise InvalidArgumentError(
            "file-like object read() must return bytes or str",
            code="invalid_argument",
        )
    if isinstance(data, Iterable):
        return cast(Iterable[bytes], data)
    raise InvalidArgumentError(
        "unsupported data type for files.write()",
        code="invalid_argument",
    )


def _invoke_sync_cb(cb: Callable[[_T], Any] | None, payload: _T) -> None:
    if cb is None:
        return
    try:
        cb(payload)
    except BaseException as exc:
        raise _CallbackFailure(exc) from exc


class SandboxFiles:
    """Read and write files inside a sandbox (``sb.files``)."""

    def __init__(self, sandbox_id: str, http: SyncHttpClient) -> None:
        self._sandbox_id = sandbox_id
        self._http = http

    def _path(self) -> str:
        return f"{_sandbox_path(self._sandbox_id)}/files"

    def _params(self, path: str, label: str | None) -> dict[str, str]:
        params: dict[str, str] = {"path": path}
        if label:
            params["label"] = label
        return params

    def read_bytes(
        self,
        path: str,
        *,
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> bytes:
        """Read a file and return its raw bytes."""
        _check_path(path)
        return self._http.read_bytes(
            "GET",
            self._path(),
            params=self._params(path, label),
            timeout=request_timeout,
            retry=True,
        )

    def read_text(
        self,
        path: str,
        *,
        encoding: str = "utf-8",
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> str:
        """Read a file and decode it as text (UTF-8 by default)."""
        return self.read_bytes(path, label=label, request_timeout=request_timeout).decode(encoding)

    @contextmanager
    def stream(
        self,
        path: str,
        *,
        label: str | None = None,
        chunk_size: int | None = None,
        request_timeout: float | None = None,
    ) -> Iterator[Iterator[bytes]]:
        """Stream a file's raw bytes inside a context manager."""
        _check_path(path)
        with self._http.stream(
            "GET",
            self._path(),
            params=self._params(path, label),
            accept="application/octet-stream",
            timeout=request_timeout,
            retry=True,
        ) as resp:
            yield resp.iter_bytes(chunk_size=chunk_size)

    def write(
        self,
        path: str,
        data: SyncUploadData,
        *,
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> None:
        """Create or overwrite a file (creating missing parent directories)."""
        _check_path(path)
        content = _to_sync_content(data)
        self._http.empty(
            "PUT",
            self._path(),
            params=self._params(path, label),
            content=content,
            content_type="application/octet-stream",
            timeout=request_timeout,
            retry=False,
        )


class Sandbox:
    """Handle to a running Druido sandbox.

    Using ``with client.sandboxes.create(...) as sb:`` deletes the sandbox on
    exit without closing the parent :class:`Druido` client's connection pool.
    """

    def __init__(
        self,
        *,
        sandbox_id: str,
        provider: str,
        region: str | None,
        routing: RoutingInfo | None,
        http: SyncHttpClient,
        compute_generation: int | None = None,
    ) -> None:
        self.id = sandbox_id
        self.provider = provider
        self.region = region
        self.routing = routing
        self.compute_generation = compute_generation
        self._http = http
        self.files = SandboxFiles(sandbox_id, http)

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.delete(missing_ok=True)

    def exec(
        self,
        cmd: str,
        *,
        shell: CommandShell = DEFAULT_COMMAND_SHELL,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        timeout: int | float = DEFAULT_COMMAND_TIMEOUT_S,
        label: str | None = None,
        idempotent: bool = False,
        on_stdout: SyncOutputCallback | None = None,
        on_stderr: SyncOutputCallback | None = None,
        on_migrated: SyncMigratedCallback | None = None,
        on_retry: SyncRetryCallback | None = None,
        check: bool = False,
        request_timeout: float | None = None,
    ) -> ExecResult:
        """Run ``cmd`` in the sandbox and return an :class:`ExecResult`.

        Args:
            cmd: Shell command line to execute.
            shell: ``"auto"`` (default, login bash when present else sh), ``"sh"``, or ``"bash"``.
            env: Extra environment variables for this command only.
            cwd: Working directory for this command.
            timeout: Command timeout in **seconds** (default 60; ``0`` = no limit, up to 24h).
            label: Optional operation label for ``GET /v1/stats?group_by=label``.
            idempotent: Allow rollback to the pre-exec checkpoint and replay if compute dies mid-exec.
            on_stdout: Optional streaming callback for stdout chunks (enables SSE).
            on_stderr: Optional streaming callback for stderr chunks (enables SSE).
            on_migrated: Optional callback fired on SSE ``migrated`` events (enables SSE).
            on_retry: Optional callback fired on SSE ``retry`` events (enables SSE).
            check: If ``True``, raise :class:`CommandExitError` when ``exit_code != 0``.
            request_timeout: Per-call HTTP timeout override in seconds.
        """
        body, command_ms = build_exec_body(
            cmd=cmd,
            shell=shell,
            env=env,
            cwd=cwd,
            timeout=timeout,
            label=label,
            idempotent=idempotent,
        )

        eff_req_timeout = resolve_call_timeout(request_timeout, self._http.config.request_timeout)
        streaming = any(cb is not None for cb in (on_stdout, on_stderr, on_migrated, on_retry))

        if streaming:
            result = self._exec_streaming(
                body=body,
                timeout=timeout,
                eff_req_timeout=eff_req_timeout,
                on_stdout=on_stdout,
                on_stderr=on_stderr,
                on_migrated=on_migrated,
                on_retry=on_retry,
            )
        else:
            if timeout == 0 or eff_req_timeout is None:
                read_timeout: float | None = None
            else:
                read_timeout = (command_ms / 1000.0) + eff_req_timeout
            raw = self._http.json(
                "POST",
                f"{_sandbox_path(self.id)}/exec",
                json_body=body,
                timeout=request_timeout,
                read_timeout=read_timeout,
                use_custom_read=True,
                retry=False,
            )
            result = parse_exec_result(raw)

        if result.provider:
            self.provider = result.provider
        if result.compute_generation is not None:
            self.compute_generation = result.compute_generation
        if check and result.exit_code != 0:
            raise CommandExitError(result)
        return result

    def _exec_streaming(
        self,
        *,
        body: Mapping[str, Any],
        timeout: int | float,
        eff_req_timeout: float | None,
        on_stdout: SyncOutputCallback | None,
        on_stderr: SyncOutputCallback | None,
        on_migrated: SyncMigratedCallback | None,
        on_retry: SyncRetryCallback | None,
    ) -> ExecResult:
        if timeout == 0 or eff_req_timeout is None:
            read_timeout: float | None = None
        else:
            read_timeout = max(_SSE_KEEPALIVE_READ_FLOOR_S, eff_req_timeout)

        try:
            with self._http.stream(
                "POST",
                f"{_sandbox_path(self.id)}/exec",
                json_body=body,
                accept="text/event-stream",
                timeout=eff_req_timeout if eff_req_timeout is not None else 0,
                read_timeout=read_timeout,
                use_custom_read=True,
                retry=False,
            ) as resp:
                request_id = resp.headers.get("x-request-id") or None
                content_type = resp.headers.get("content-type", "")
                if "text/event-stream" not in content_type:
                    # Fallback if an intermediary returned collected JSON.
                    resp.read()
                    res = parse_exec_result(resp.json())
                    if res.stdout:
                        _invoke_sync_cb(on_stdout, res.stdout)
                    if res.stderr:
                        _invoke_sync_cb(on_stderr, res.stderr)
                    return res

                parser = SSEParser()
                stdout_parts: list[str] = []
                stderr_parts: list[str] = []

                def handle_event(event: str, data: str) -> ExecResult | None:
                    if event == "stdout":
                        text = parse_sse_output(data, request_id)
                        stdout_parts.append(text)
                        _invoke_sync_cb(on_stdout, text)
                    elif event == "stderr":
                        text = parse_sse_output(data, request_id)
                        stderr_parts.append(text)
                        _invoke_sync_cb(on_stderr, text)
                    elif event == "migrated":
                        migrated = parse_sse_migrated(data, request_id)
                        if migrated.provider:
                            self.provider = migrated.provider
                        self.compute_generation = migrated.compute_generation
                        _invoke_sync_cb(on_migrated, migrated)
                    elif event == "retry":
                        retry = parse_sse_retry(data, request_id)
                        if retry.provider:
                            self.provider = retry.provider
                        self.compute_generation = retry.compute_generation
                        # Server flushes dead-attempt output before emitting retry; reset so ExecResult reflects the replay.
                        stdout_parts.clear()
                        stderr_parts.clear()
                        _invoke_sync_cb(on_retry, retry)
                    elif event == "exit":
                        return parse_sse_exit(
                            data,
                            request_id,
                            stdout="".join(stdout_parts),
                            stderr="".join(stderr_parts),
                        )
                    elif event == "error":
                        err_body = parse_sse_error(data, request_id)
                        raise error_from_envelope(err_body, request_id=request_id)
                    return None

                for chunk in resp.iter_bytes():
                    if not chunk:
                        continue
                    for ev in parser.push(chunk):
                        res_ev = handle_event(ev.event, ev.data)
                        if res_ev is not None:
                            return res_ev

                for ev in parser.end():
                    if ev.event in {"exit", "error"}:
                        res_ev = handle_event(ev.event, ev.data)
                        if res_ev is not None:
                            return res_ev

                raise StreamError(
                    "stream ended before the command finished",
                    code="stream_error",
                    request_id=request_id,
                )
        except _CallbackFailure as cb_err:
            raise cb_err.inner from None

    def migrate(
        self,
        *,
        providers: Sequence[str] | None = None,
        region: str | None = None,
        strategy: RoutingStrategy | None = None,
        exclude_current: bool | None = None,
        force: bool = False,
        request_timeout: float | None = None,
    ) -> MigrateResult:
        """Live-migrate this portable sandbox to another eligible provider."""
        body = build_migrate_sandbox_body(
            providers=providers,
            region=region,
            strategy=strategy,
            exclude_current=exclude_current,
            force=force,
        )
        raw = self._http.json(
            "POST",
            f"{_sandbox_path(self.id)}/migrate",
            json_body=body,
            timeout=request_timeout,
            default_timeout=self._http.config.create_timeout,
            retry=False,
        )
        result = parse_migrate_result(raw)
        self.provider = result.sandbox.provider
        self.region = result.sandbox.region
        self.compute_generation = result.compute_generation
        return result

    def recover(
        self,
        *,
        providers: Sequence[str] | None = None,
        region: str | None = None,
        strategy: RoutingStrategy | None = None,
        timeout: int | float | None = None,
        restore_checkpoint: str | None = None,
        request_timeout: float | None = None,
    ) -> RecoverResult:
        """Recover a stopped or lost portable sandbox onto fresh compute."""
        body = build_recover_sandbox_body(
            providers=providers,
            region=region,
            strategy=strategy,
            timeout=timeout,
            restore_checkpoint=restore_checkpoint,
        )
        raw = self._http.json(
            "POST",
            f"{_sandbox_path(self.id)}/recover",
            json_body=body,
            timeout=request_timeout,
            default_timeout=self._http.config.create_timeout,
            retry=False,
        )
        result = parse_recover_result(raw)
        self.provider = result.sandbox.provider
        self.region = result.sandbox.region
        self.compute_generation = result.sandbox.compute_generation
        return result

    def get_info(self, *, request_timeout: float | None = None) -> SandboxInfo:
        """Fetch fresh sandbox state and metadata from the server."""
        raw = self._http.json(
            "GET",
            _sandbox_path(self.id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_sandbox_info(raw)

    def is_running(self, *, request_timeout: float | None = None) -> bool:
        """Return ``True`` while the sandbox is in the ``running`` state."""
        try:
            return self.get_info(request_timeout=request_timeout).state == "running"
        except SandboxNotFoundError:
            return False

    def set_timeout(
        self,
        timeout: int | float,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Reset the sandbox lifetime to ``timeout`` seconds from now."""
        body = {"timeout_s": seconds_to_timeout_s(timeout, "timeout")}
        raw = self._http.json(
            "POST",
            f"{_sandbox_path(self.id)}/timeout",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_sandbox_info(raw)

    def delete(
        self,
        *,
        missing_ok: bool = True,
        request_timeout: float | None = None,
    ) -> bool:
        """Destroy the sandbox. Returns ``False`` if not found when ``missing_ok=True``."""
        try:
            self._http.empty(
                "DELETE",
                _sandbox_path(self.id),
                timeout=request_timeout,
                retry=False,
            )
            return True
        except SandboxNotFoundError:
            if missing_ok:
                return False
            raise


class Sandboxes:
    """Sandbox lifecycle resource (``client.sandboxes``)."""

    def __init__(self, http: SyncHttpClient) -> None:
        self._http = http

    def create(
        self,
        template: str | None = None,
        *,
        cpu: int | None = None,
        memory_mb: int | None = None,
        timeout: int | float | None = None,
        env: Mapping[str, str] | None = None,
        metadata: Mapping[str, str] | None = None,
        workload_type: str | None = None,
        routing: RoutingOptions | RoutingOptionsDict | None = None,
        network: NetworkOptions | NetworkOptionsDict | None = None,
        mounts: Sequence[MountRequest | MountRequestDict] | None = None,
        portability: PortabilityPolicy | PortabilityPolicyDict | None = None,
        request_timeout: float | None = None,
    ) -> Sandbox:
        """Create a sandbox and return a live :class:`Sandbox` handle."""
        resolved_routing = (
            coerce_routing(routing) if routing is not None else self._http.config.default_routing
        )
        resolved_network = coerce_network(network)
        resolved_mounts = coerce_mounts(mounts)
        resolved_portability = coerce_portability(portability)
        resolved_workload = (
            workload_type if workload_type is not None else self._http.config.default_workload_type
        )
        body, requested_egress = build_create_sandbox_body(
            template=template,
            cpu=cpu,
            memory_mb=memory_mb,
            timeout=timeout,
            env=env,
            metadata=metadata,
            workload_type=resolved_workload,
            routing=resolved_routing,
            network=resolved_network,
            mounts=resolved_mounts,
            portability=resolved_portability,
        )

        raw = self._http.json(
            "POST",
            "/v1/sandboxes",
            json_body=body,
            timeout=request_timeout,
            default_timeout=self._http.config.create_timeout,
            retry=False,
        )
        sandbox_id = str(raw["id"])
        net_raw = raw.get("network")
        echoed_egress = net_raw.get("egress") if isinstance(net_raw, Mapping) else None

        if requested_egress == "none" and echoed_egress != "none":
            # Fail closed: a server that ignored network.egress="none" created
            # a sandbox with internet access. Destroy it before raising.
            with suppress(Exception):
                self.delete(sandbox_id, missing_ok=True)
            raise DruidoError(
                f"server ignored network.egress 'none' (sandbox {sandbox_id} reports "
                f"{echoed_egress!r}); the sandbox was deleted. Upgrade the Druido server.",
                code="unsupported",
            )

        region = raw.get("region")
        return Sandbox(
            sandbox_id=sandbox_id,
            provider=str(raw["provider"]),
            region=region if isinstance(region, str) and region else None,
            routing=parse_routing_info(raw),
            http=self._http,
            compute_generation=opt_int(raw, "compute_generation"),
        )

    def connect(
        self,
        sandbox_id: str,
        *,
        timeout: int | float | None = None,
        request_timeout: float | None = None,
    ) -> Sandbox:
        """Attach to an existing non-ended sandbox by ID."""
        info = self.get(sandbox_id, request_timeout=request_timeout)
        if info.state == "ended":
            raise SandboxNotFoundError(
                f"sandbox {sandbox_id} has ended",
                code="sandbox_not_found",
            )
        if timeout is not None:
            requested_s = seconds_to_timeout_s(timeout, "timeout")
            remaining_s = (info.expires_at - datetime.now(timezone.utc)).total_seconds()
            if requested_s > remaining_s:
                self.set_timeout(sandbox_id, requested_s, request_timeout=request_timeout)
        return Sandbox(
            sandbox_id=info.id,
            provider=info.provider,
            region=info.region,
            routing=None,
            http=self._http,
            compute_generation=info.compute_generation,
        )

    def get(
        self,
        sandbox_id: str,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Get metadata for any sandbox (including ended ones to inspect cost/end_reason)."""
        raw = self._http.json(
            "GET",
            _sandbox_path(sandbox_id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_sandbox_info(raw)

    def list(
        self,
        *,
        state: SandboxState | None = None,
        provider: str | None = None,
        limit: int | None = None,
        request_timeout: float | None = None,
    ) -> list[SandboxInfo]:
        """List sandboxes owned by this API key, newest first."""
        params: dict[str, str | int] = {}
        if state is not None:
            params["state"] = state
        if provider is not None:
            params["provider"] = provider
        if limit is not None:
            params["limit"] = validate_limit(limit)

        raw = self._http.json(
            "GET",
            "/v1/sandboxes",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_sandbox_info(sb) for sb in (raw.get("sandboxes") or [])]

    def set_timeout(
        self,
        sandbox_id: str,
        timeout: int | float,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Reset a sandbox's remaining lifetime to ``timeout`` seconds from now."""
        body = {"timeout_s": seconds_to_timeout_s(timeout, "timeout")}
        raw = self._http.json(
            "POST",
            f"{_sandbox_path(sandbox_id)}/timeout",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_sandbox_info(raw)

    def delete(
        self,
        sandbox_id: str,
        *,
        missing_ok: bool = False,
        request_timeout: float | None = None,
    ) -> bool:
        """Destroy a sandbox by ID."""
        try:
            self._http.empty(
                "DELETE",
                _sandbox_path(sandbox_id),
                timeout=request_timeout,
                retry=False,
            )
            return True
        except SandboxNotFoundError:
            if missing_ok:
                return False
            raise


class Volumes:
    """Durable volume lifecycle, checkpoints, and direct file access (``client.volumes``)."""

    def __init__(self, http: SyncHttpClient) -> None:
        self._http = http

    def create(
        self,
        *,
        name: str | None = None,
        backend: str | None = None,
        region: str | None = None,
        metadata: Mapping[str, str] | None = None,
        from_volume_id: str | None = None,
        from_checkpoint: str | None = None,
        request_timeout: float | None = None,
    ) -> Volume:
        """Create or branch a durable volume."""
        body = build_create_volume_body(
            name=name,
            backend=backend,
            region=region,
            metadata=metadata,
            from_volume_id=from_volume_id,
            from_checkpoint=from_checkpoint,
        )
        raw = self._http.json(
            "POST",
            "/v1/volumes",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume(raw)

    def list(
        self,
        *,
        backend: str | None = None,
        state: VolumeState | None = None,
        limit: int | None = None,
        request_timeout: float | None = None,
    ) -> list[Volume]:
        """List persistent volumes."""
        params: dict[str, str | int] = {}
        if backend is not None:
            params["backend"] = backend
        if state is not None:
            params["state"] = validate_volume_state(state)
        if limit is not None:
            params["limit"] = validate_limit(limit)
        raw = self._http.json(
            "GET",
            "/v1/volumes",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume(v) for v in (raw.get("volumes") or [])]

    def get(self, volume_id: str, *, request_timeout: float | None = None) -> Volume:
        """Get metadata for a volume."""
        raw = self._http.json(
            "GET",
            _volume_path(volume_id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_volume(raw)

    def delete(
        self,
        volume_id: str,
        *,
        force: bool = False,
        missing_ok: bool = False,
        request_timeout: float | None = None,
    ) -> bool:
        """Delete a volume. Pass ``force=True`` to revoke an orphaned attachment."""
        params: dict[str, str] | None = {"force": "true"} if force else None
        try:
            self._http.empty(
                "DELETE",
                _volume_path(volume_id),
                params=params,
                timeout=request_timeout,
                retry=False,
            )
            return True
        except VolumeNotFoundError:
            if missing_ok:
                return False
            raise

    def sync(self, volume_id: str, *, request_timeout: float | None = None) -> Volume:
        """Verify and mark a volume synced."""
        raw = self._http.json(
            "POST",
            f"{_volume_path(volume_id)}/sync",
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume(raw)

    def create_checkpoint(
        self,
        volume_id: str,
        name: str,
        *,
        request_timeout: float | None = None,
    ) -> VolumeCheckpoint:
        """Create a named immutable checkpoint of a volume."""
        body = {"name": validate_checkpoint_name(name)}
        raw = self._http.json(
            "POST",
            f"{_volume_path(volume_id)}/checkpoints",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume_checkpoint(raw)

    def list_checkpoints(
        self,
        volume_id: str,
        *,
        request_timeout: float | None = None,
    ) -> builtins.list[VolumeCheckpoint]:
        """List checkpoints of a volume."""
        raw = self._http.json(
            "GET",
            f"{_volume_path(volume_id)}/checkpoints",
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume_checkpoint(c) for c in (raw.get("checkpoints") or [])]

    def read_file(
        self,
        volume_id: str,
        path: str,
        *,
        request_timeout: float | None = None,
    ) -> bytes:
        """Read a file directly from a volume without booting compute."""
        _check_path(path)
        return self._http.read_bytes(
            "GET",
            f"{_volume_path(volume_id)}/files",
            params={"path": path},
            accept="application/octet-stream",
            timeout=request_timeout,
            retry=True,
        )

    def write_file(
        self,
        volume_id: str,
        path: str,
        data: SyncUploadData,
        *,
        request_timeout: float | None = None,
    ) -> None:
        """Write a file directly into a volume without booting compute."""
        _check_path(path)
        content = _to_sync_content(data)
        self._http.empty(
            "PUT",
            f"{_volume_path(volume_id)}/files",
            params={"path": path},
            content=content,
            content_type="application/octet-stream",
            timeout=request_timeout,
            retry=False,
        )

    def list_files(
        self,
        volume_id: str,
        *,
        dir: str | None = None,
        request_timeout: float | None = None,
    ) -> builtins.list[VolumeFileEntry]:
        """List a directory inside a volume without booting compute."""
        # Omit `path` query param because the server treats any `?path=` as a file download.
        params: dict[str, str] | None = {"dir": dir} if dir else None
        raw = self._http.json(
            "GET",
            f"{_volume_path(volume_id)}/files",
            params=params,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume_file_entry(e) for e in (raw.get("entries") or [])]


class Providers:
    """Provider health, capabilities, and rolling stats (``client.providers``)."""

    def __init__(self, http: SyncHttpClient) -> None:
        self._http = http

    def list(
        self,
        *,
        window: int | None = None,
        request_timeout: float | None = None,
    ) -> ProvidersResponse:
        """List configured providers with health, breaker state, and rolling stats."""
        params: dict[str, int] | None = None
        if window is not None:
            params = {"window_s": validate_window_s(window, "window")}
        raw = self._http.json(
            "GET",
            "/v1/providers",
            params=params,
            timeout=request_timeout,
            retry=True,
        )
        return parse_providers_response(raw)


class Stats:
    """Analytics resource (``client.stats``)."""

    def __init__(self, http: SyncHttpClient) -> None:
        self._http = http

    def get(
        self,
        *,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        group_by: Sequence[GroupByDimension] | None = None,
        request_timeout: float | None = None,
    ) -> StatsReport:
        """Fetch latency, cost, cold/warm, and strategy analytics over ``[since, until)``."""
        params: dict[str, str] = {}
        if since is not None:
            params["since"] = format_rfc3339(since)
        if until is not None:
            params["until"] = format_rfc3339(until)
        if group_by is not None:
            # Explicit empty sequence sends `group_by=` for a single overall group.
            params["group_by"] = ",".join(group_by)

        raw = self._http.json(
            "GET",
            "/v1/stats",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return parse_stats_report(raw)


class Druido:
    """Synchronous client for the Druido sandbox control plane."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        request_timeout: float | None = DEFAULT_REQUEST_TIMEOUT,
        create_timeout: float | None = DEFAULT_CREATE_TIMEOUT,
        retries: int = DEFAULT_RETRIES,
        headers: Mapping[str, str] | None = None,
        default_routing: RoutingOptions | RoutingOptionsDict | None = None,
        default_workload_type: str | None = None,
        http_client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._config = resolve_config(
            api_key=api_key,
            base_url=base_url,
            request_timeout=request_timeout,
            create_timeout=create_timeout,
            retries=retries,
            headers=headers,
            default_routing=default_routing,
            default_workload_type=default_workload_type,
        )
        self._http = SyncHttpClient(
            self._config,
            http_client=http_client,
            transport=transport,
        )
        self.sandboxes = Sandboxes(self._http)
        self.volumes = Volumes(self._http)
        self.providers = Providers(self._http)
        self.stats = Stats(self._http)

    def health(self, *, request_timeout: float | None = None) -> HealthStatus:
        """Check server liveness (``GET /healthz``)."""
        raw = self._http.json(
            "GET",
            "/healthz",
            timeout=request_timeout,
            retry=True,
            include_auth=False,
        )
        return parse_health_status(raw)

    def close(self) -> None:
        """Close the underlying HTTP connection pool (if owned by this client)."""
        self._http.close()

    def __enter__(self) -> Druido:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
