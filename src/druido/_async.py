from __future__ import annotations

import builtins
import inspect
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from typing import IO, Any, TypeVar

import httpx

from ._async_http import AsyncHttpClient
from ._config import (
    DEFAULT_CREATE_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_RETRIES,
    resolve_config,
)
from ._errors import (
    CommandExitError,
    DruidoError,
    SandboxNotFoundError,
    StreamError,
    VolumeNotFoundError,
    error_from_envelope,
)
from ._http import (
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
from ._sync import (
    _SSE_KEEPALIVE_READ_FLOOR_S,
    DEFAULT_COMMAND_TIMEOUT_S,
    _CallbackFailure,
    _check_path,
    _sandbox_path,
    _to_sync_content,
    _volume_path,
)

_T = TypeVar("_T")

AsyncUploadData = (
    str
    | bytes
    | bytearray
    | memoryview
    | IO[bytes]
    | IO[str]
    | Iterable[bytes]
    | AsyncIterable[bytes]
)
AsyncOutputCallback = Callable[[str], Any | Awaitable[Any]]
AsyncMigratedCallback = Callable[[ExecMigratedEvent], Any | Awaitable[Any]]
AsyncRetryCallback = Callable[[ExecRetryEvent], Any | Awaitable[Any]]


def _to_async_content(
    data: AsyncUploadData,
) -> bytes | Iterable[bytes] | AsyncIterable[bytes]:
    if isinstance(data, AsyncIterable):
        return data
    return _to_sync_content(data)


async def _invoke_async_cb(cb: Callable[[_T], Any | Awaitable[Any]] | None, payload: _T) -> None:
    if cb is None:
        return
    try:
        res = cb(payload)
        if inspect.isawaitable(res):
            await res
    except BaseException as exc:
        raise _CallbackFailure(exc) from exc


class AsyncSandboxFiles:
    """Async file operations inside a sandbox (``sb.files``)."""

    def __init__(self, sandbox_id: str, http: AsyncHttpClient) -> None:
        self._sandbox_id = sandbox_id
        self._http = http

    def _path(self) -> str:
        return f"{_sandbox_path(self._sandbox_id)}/files"

    def _params(self, path: str, label: str | None) -> dict[str, str]:
        params: dict[str, str] = {"path": path}
        if label:
            params["label"] = label
        return params

    async def read_bytes(
        self,
        path: str,
        *,
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> bytes:
        """Read a file and return its raw bytes."""
        _check_path(path)
        return await self._http.read_bytes(
            "GET",
            self._path(),
            params=self._params(path, label),
            timeout=request_timeout,
            retry=True,
        )

    async def read_text(
        self,
        path: str,
        *,
        encoding: str = "utf-8",
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> str:
        """Read a file and decode it as text (UTF-8 by default)."""
        data = await self.read_bytes(path, label=label, request_timeout=request_timeout)
        return data.decode(encoding)

    @asynccontextmanager
    async def stream(
        self,
        path: str,
        *,
        label: str | None = None,
        chunk_size: int | None = None,
        request_timeout: float | None = None,
    ) -> AsyncIterator[AsyncIterator[bytes]]:
        """Stream a file's raw bytes inside an async context manager."""
        _check_path(path)
        async with self._http.stream(
            "GET",
            self._path(),
            params=self._params(path, label),
            accept="application/octet-stream",
            timeout=request_timeout,
            retry=True,
        ) as resp:
            yield resp.aiter_bytes(chunk_size=chunk_size)

    async def write(
        self,
        path: str,
        data: AsyncUploadData,
        *,
        label: str | None = None,
        request_timeout: float | None = None,
    ) -> None:
        """Create or overwrite a file (creating missing parent directories)."""
        _check_path(path)
        content = _to_async_content(data)
        await self._http.empty(
            "PUT",
            self._path(),
            params=self._params(path, label),
            content=content,
            content_type="application/octet-stream",
            timeout=request_timeout,
            retry=False,
        )


class AsyncSandbox:
    """Async handle to a running Druido sandbox.

    Using ``async with await client.sandboxes.create(...) as sb:`` deletes the
    sandbox on exit without closing the parent :class:`AsyncDruido` client.
    """

    def __init__(
        self,
        *,
        sandbox_id: str,
        provider: str,
        region: str | None,
        routing: RoutingInfo | None,
        http: AsyncHttpClient,
        compute_generation: int | None = None,
    ) -> None:
        self.id = sandbox_id
        self.provider = provider
        self.region = region
        self.routing = routing
        self.compute_generation = compute_generation
        self._http = http
        self.files = AsyncSandboxFiles(sandbox_id, http)

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.delete(missing_ok=True)

    async def exec(
        self,
        cmd: str,
        *,
        shell: CommandShell = DEFAULT_COMMAND_SHELL,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        timeout: int | float = DEFAULT_COMMAND_TIMEOUT_S,
        label: str | None = None,
        idempotent: bool = False,
        on_stdout: AsyncOutputCallback | None = None,
        on_stderr: AsyncOutputCallback | None = None,
        on_migrated: AsyncMigratedCallback | None = None,
        on_retry: AsyncRetryCallback | None = None,
        check: bool = False,
        request_timeout: float | None = None,
    ) -> ExecResult:
        """Run ``cmd`` in the sandbox and return an :class:`ExecResult`.

        Both synchronous and asynchronous ``on_stdout``, ``on_stderr``,
        ``on_migrated``, and ``on_retry`` callbacks are supported and awaited in order.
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
            result = await self._exec_streaming(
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
            raw = await self._http.json(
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

    async def _exec_streaming(
        self,
        *,
        body: Mapping[str, Any],
        timeout: int | float,
        eff_req_timeout: float | None,
        on_stdout: AsyncOutputCallback | None,
        on_stderr: AsyncOutputCallback | None,
        on_migrated: AsyncMigratedCallback | None,
        on_retry: AsyncRetryCallback | None,
    ) -> ExecResult:
        if timeout == 0 or eff_req_timeout is None:
            read_timeout: float | None = None
        else:
            read_timeout = max(_SSE_KEEPALIVE_READ_FLOOR_S, eff_req_timeout)

        try:
            async with self._http.stream(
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
                    await resp.aread()
                    res = parse_exec_result(resp.json())
                    if res.stdout:
                        await _invoke_async_cb(on_stdout, res.stdout)
                    if res.stderr:
                        await _invoke_async_cb(on_stderr, res.stderr)
                    return res

                parser = SSEParser()
                stdout_parts: list[str] = []
                stderr_parts: list[str] = []

                async def handle_event(event: str, data: str) -> ExecResult | None:
                    if event == "stdout":
                        text = parse_sse_output(data, request_id)
                        stdout_parts.append(text)
                        await _invoke_async_cb(on_stdout, text)
                    elif event == "stderr":
                        text = parse_sse_output(data, request_id)
                        stderr_parts.append(text)
                        await _invoke_async_cb(on_stderr, text)
                    elif event == "migrated":
                        migrated = parse_sse_migrated(data, request_id)
                        if migrated.provider:
                            self.provider = migrated.provider
                        self.compute_generation = migrated.compute_generation
                        await _invoke_async_cb(on_migrated, migrated)
                    elif event == "retry":
                        retry = parse_sse_retry(data, request_id)
                        if retry.provider:
                            self.provider = retry.provider
                        self.compute_generation = retry.compute_generation
                        # Server flushes dead-attempt output before emitting retry; reset so ExecResult reflects the replay.
                        stdout_parts.clear()
                        stderr_parts.clear()
                        await _invoke_async_cb(on_retry, retry)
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

                async for chunk in resp.aiter_bytes():
                    if not chunk:
                        continue
                    for ev in parser.push(chunk):
                        res_ev = await handle_event(ev.event, ev.data)
                        if res_ev is not None:
                            return res_ev

                for ev in parser.end():
                    if ev.event in {"exit", "error"}:
                        res_ev = await handle_event(ev.event, ev.data)
                        if res_ev is not None:
                            return res_ev

                raise StreamError(
                    "stream ended before the command finished",
                    code="stream_error",
                    request_id=request_id,
                )
        except _CallbackFailure as cb_err:
            raise cb_err.inner from None

    async def migrate(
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
        raw = await self._http.json(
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

    async def recover(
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
        raw = await self._http.json(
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

    async def get_info(self, *, request_timeout: float | None = None) -> SandboxInfo:
        """Fetch fresh sandbox state and metadata from the server."""
        raw = await self._http.json(
            "GET",
            _sandbox_path(self.id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_sandbox_info(raw)

    async def is_running(self, *, request_timeout: float | None = None) -> bool:
        """Return ``True`` while the sandbox is in the ``running`` state."""
        try:
            return (await self.get_info(request_timeout=request_timeout)).state == "running"
        except SandboxNotFoundError:
            return False

    async def set_timeout(
        self,
        timeout: int | float,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Reset the sandbox lifetime to ``timeout`` seconds from now."""
        body = {"timeout_s": seconds_to_timeout_s(timeout, "timeout")}
        raw = await self._http.json(
            "POST",
            f"{_sandbox_path(self.id)}/timeout",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_sandbox_info(raw)

    async def delete(
        self,
        *,
        missing_ok: bool = True,
        request_timeout: float | None = None,
    ) -> bool:
        """Destroy the sandbox. Returns ``False`` if not found when ``missing_ok=True``."""
        try:
            await self._http.empty(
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


class AsyncSandboxes:
    """Async sandbox lifecycle resource (``client.sandboxes``)."""

    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http

    async def create(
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
    ) -> AsyncSandbox:
        """Create a sandbox and return a live :class:`AsyncSandbox` handle."""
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

        raw = await self._http.json(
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
            with suppress(Exception):
                await self.delete(sandbox_id, missing_ok=True)
            raise DruidoError(
                f"server ignored network.egress 'none' (sandbox {sandbox_id} reports "
                f"{echoed_egress!r}); the sandbox was deleted. Upgrade the Druido server.",
                code="unsupported",
            )

        region = raw.get("region")
        return AsyncSandbox(
            sandbox_id=sandbox_id,
            provider=str(raw["provider"]),
            region=region if isinstance(region, str) and region else None,
            routing=parse_routing_info(raw),
            http=self._http,
            compute_generation=opt_int(raw, "compute_generation"),
        )

    async def connect(
        self,
        sandbox_id: str,
        *,
        timeout: int | float | None = None,
        request_timeout: float | None = None,
    ) -> AsyncSandbox:
        """Attach to an existing non-ended sandbox by ID."""
        info = await self.get(sandbox_id, request_timeout=request_timeout)
        if info.state == "ended":
            raise SandboxNotFoundError(
                f"sandbox {sandbox_id} has ended",
                code="sandbox_not_found",
            )
        if timeout is not None:
            requested_s = seconds_to_timeout_s(timeout, "timeout")
            remaining_s = (info.expires_at - datetime.now(timezone.utc)).total_seconds()
            if requested_s > remaining_s:
                await self.set_timeout(sandbox_id, requested_s, request_timeout=request_timeout)
        return AsyncSandbox(
            sandbox_id=info.id,
            provider=info.provider,
            region=info.region,
            routing=None,
            http=self._http,
            compute_generation=info.compute_generation,
        )

    async def get(
        self,
        sandbox_id: str,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Get metadata for any sandbox (including ended ones)."""
        raw = await self._http.json(
            "GET",
            _sandbox_path(sandbox_id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_sandbox_info(raw)

    async def list(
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

        raw = await self._http.json(
            "GET",
            "/v1/sandboxes",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_sandbox_info(sb) for sb in (raw.get("sandboxes") or [])]

    async def set_timeout(
        self,
        sandbox_id: str,
        timeout: int | float,
        *,
        request_timeout: float | None = None,
    ) -> SandboxInfo:
        """Reset a sandbox's remaining lifetime to ``timeout`` seconds from now."""
        body = {"timeout_s": seconds_to_timeout_s(timeout, "timeout")}
        raw = await self._http.json(
            "POST",
            f"{_sandbox_path(sandbox_id)}/timeout",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_sandbox_info(raw)

    async def delete(
        self,
        sandbox_id: str,
        *,
        missing_ok: bool = False,
        request_timeout: float | None = None,
    ) -> bool:
        """Destroy a sandbox by ID."""
        try:
            await self._http.empty(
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


class AsyncVolumes:
    """Async durable volume lifecycle, checkpoints, and direct file access (``client.volumes``)."""

    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http

    async def create(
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
        raw = await self._http.json(
            "POST",
            "/v1/volumes",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume(raw)

    async def list(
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
        raw = await self._http.json(
            "GET",
            "/v1/volumes",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume(v) for v in (raw.get("volumes") or [])]

    async def get(self, volume_id: str, *, request_timeout: float | None = None) -> Volume:
        """Get metadata for a volume."""
        raw = await self._http.json(
            "GET",
            _volume_path(volume_id),
            timeout=request_timeout,
            retry=True,
        )
        return parse_volume(raw)

    async def delete(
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
            await self._http.empty(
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

    async def sync(self, volume_id: str, *, request_timeout: float | None = None) -> Volume:
        """Verify and mark a volume synced."""
        raw = await self._http.json(
            "POST",
            f"{_volume_path(volume_id)}/sync",
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume(raw)

    async def create_checkpoint(
        self,
        volume_id: str,
        name: str,
        *,
        request_timeout: float | None = None,
    ) -> VolumeCheckpoint:
        """Create a named immutable checkpoint of a volume."""
        body = {"name": validate_checkpoint_name(name)}
        raw = await self._http.json(
            "POST",
            f"{_volume_path(volume_id)}/checkpoints",
            json_body=body,
            timeout=request_timeout,
            retry=False,
        )
        return parse_volume_checkpoint(raw)

    async def list_checkpoints(
        self,
        volume_id: str,
        *,
        request_timeout: float | None = None,
    ) -> builtins.list[VolumeCheckpoint]:
        """List checkpoints of a volume."""
        raw = await self._http.json(
            "GET",
            f"{_volume_path(volume_id)}/checkpoints",
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume_checkpoint(c) for c in (raw.get("checkpoints") or [])]

    async def read_file(
        self,
        volume_id: str,
        path: str,
        *,
        request_timeout: float | None = None,
    ) -> bytes:
        """Read a file directly from a volume without booting compute."""
        _check_path(path)
        return await self._http.read_bytes(
            "GET",
            f"{_volume_path(volume_id)}/files",
            params={"path": path},
            accept="application/octet-stream",
            timeout=request_timeout,
            retry=True,
        )

    async def write_file(
        self,
        volume_id: str,
        path: str,
        data: AsyncUploadData,
        *,
        request_timeout: float | None = None,
    ) -> None:
        """Write a file directly into a volume without booting compute."""
        _check_path(path)
        content = _to_async_content(data)
        await self._http.empty(
            "PUT",
            f"{_volume_path(volume_id)}/files",
            params={"path": path},
            content=content,
            content_type="application/octet-stream",
            timeout=request_timeout,
            retry=False,
        )

    async def list_files(
        self,
        volume_id: str,
        *,
        dir: str | None = None,
        request_timeout: float | None = None,
    ) -> builtins.list[VolumeFileEntry]:
        """List a directory inside a volume without booting compute."""
        # Omit `path` query param because the server treats any `?path=` as a file download.
        params: dict[str, str] | None = {"dir": dir} if dir else None
        raw = await self._http.json(
            "GET",
            f"{_volume_path(volume_id)}/files",
            params=params,
            timeout=request_timeout,
            retry=True,
        )
        return [parse_volume_file_entry(e) for e in (raw.get("entries") or [])]


class AsyncProviders:
    """Async provider health, capabilities, and rolling stats (``client.providers``)."""

    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http

    async def list(
        self,
        *,
        window: int | None = None,
        request_timeout: float | None = None,
    ) -> ProvidersResponse:
        """List configured providers with health, breaker state, and rolling stats."""
        params: dict[str, int] | None = None
        if window is not None:
            params = {"window_s": validate_window_s(window, "window")}
        raw = await self._http.json(
            "GET",
            "/v1/providers",
            params=params,
            timeout=request_timeout,
            retry=True,
        )
        return parse_providers_response(raw)


class AsyncStats:
    """Async analytics resource (``client.stats``)."""

    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http

    async def get(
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
            params["group_by"] = ",".join(group_by)

        raw = await self._http.json(
            "GET",
            "/v1/stats",
            params=params or None,
            timeout=request_timeout,
            retry=True,
        )
        return parse_stats_report(raw)


class AsyncDruido:
    """Asynchronous client for the Druido sandbox control plane."""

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
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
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
        self._http = AsyncHttpClient(
            self._config,
            http_client=http_client,
            transport=transport,
        )
        self.sandboxes = AsyncSandboxes(self._http)
        self.volumes = AsyncVolumes(self._http)
        self.providers = AsyncProviders(self._http)
        self.stats = AsyncStats(self._http)

    async def health(self, *, request_timeout: float | None = None) -> HealthStatus:
        """Check server liveness (``GET /healthz``)."""
        raw = await self._http.json(
            "GET",
            "/healthz",
            timeout=request_timeout,
            retry=True,
            include_auth=False,
        )
        return parse_health_status(raw)

    async def aclose(self) -> None:
        """Close the underlying async HTTP connection pool (if owned by this client)."""
        await self._http.aclose()

    async def __aenter__(self) -> AsyncDruido:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()
