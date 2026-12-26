from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Literal, cast

from ._errors import InvalidArgumentError
from ._models import (
    BreakerState,
    CandidateSizing,
    Capabilities,
    ColdWarmOp,
    ColdWarmStats,
    CommandShell,
    CostStats,
    CredentialSource,
    EndReason,
    ErrorClass,
    ExecResult,
    GroupByDimension,
    HealthStatus,
    LatencySummary,
    MigrateResult,
    MountMode,
    MountRequest,
    MountRequestDict,
    NetworkEgress,
    NetworkOptions,
    NetworkOptionsDict,
    OpStats,
    OpType,
    PortabilityPolicy,
    PortabilityPolicyDict,
    ProviderHealth,
    ProviderInfo,
    ProviderOpStats,
    ProvidersResponse,
    RecoverResult,
    RequestedSize,
    RouteHealth,
    RoutingAttempt,
    RoutingCandidate,
    RoutingInfo,
    RoutingOptions,
    RoutingOptionsDict,
    RoutingStrategy,
    RoutingSummary,
    SandboxInfo,
    SandboxMount,
    SandboxNetwork,
    SandboxState,
    Size,
    SizeSource,
    Sizing,
    StatsReport,
    StrategyStats,
    TelemetryCounters,
    Volume,
    VolumeCheckpoint,
    VolumeFileEntry,
    VolumeState,
)

MAX_EXEC_TIMEOUT_S = 24 * 60 * 60
NO_LIMIT_EXEC_TIMEOUT_MS = MAX_EXEC_TIMEOUT_S * 1000
MAX_WINDOW_S = 31_622_400
MAX_FAILOVERS = 100

_VALID_STRATEGIES: frozenset[str] = frozenset({"priority", "cheapest", "fastest", "reliable"})
_VALID_SIZE_FITS: frozenset[str] = frozenset({"demote", "strict", "off"})
_VALID_EGRESS: frozenset[str] = frozenset({"allow", "none"})
_VALID_SHELLS: frozenset[str] = frozenset({"sh", "bash", "auto"})
_VALID_MOUNT_MODES: frozenset[str] = frozenset({"rw_exclusive", "ro", "rw_shared"})
_VALID_VOLUME_STATES: frozenset[str] = frozenset({"creating", "ready", "deleting", "deleted"})


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _opt_int(d: Mapping[str, Any], key: str) -> int | None:
    v = d.get(key)
    return int(v) if v is not None else None


def seconds_to_timeout_s(timeout: int | float, name: str = "timeout") -> int:
    """Convert a positive timeout in seconds to whole integer seconds (rounded up)."""
    if not _is_number(timeout) or not math.isfinite(timeout) or timeout <= 0:
        raise InvalidArgumentError(
            f"{name} must be a positive number of seconds",
            code="invalid_argument",
        )
    return math.ceil(timeout)


def seconds_to_exec_timeout_ms(timeout: int | float, name: str = "timeout") -> int:
    """Convert a non-negative command timeout in seconds to wire ``timeout_ms``."""
    if not _is_number(timeout) or not math.isfinite(timeout) or timeout < 0:
        raise InvalidArgumentError(
            f"{name} must be a non-negative number of seconds",
            code="invalid_argument",
        )
    if timeout > MAX_EXEC_TIMEOUT_S:
        raise InvalidArgumentError(
            f"{name} must be at most {MAX_EXEC_TIMEOUT_S} seconds (24 hours)",
            code="invalid_argument",
        )
    if timeout == 0:
        return NO_LIMIT_EXEC_TIMEOUT_MS
    return max(1, math.ceil(timeout * 1000))


def normalize_request_timeout(
    timeout: float | None,
    name: str = "request_timeout",
) -> float | None:
    """Normalize an HTTP timeout in seconds; ``None`` or ``0`` disables it."""
    if timeout is None:
        return None
    if not _is_number(timeout) or not math.isfinite(timeout) or timeout < 0:
        raise InvalidArgumentError(
            f"{name} must be a non-negative number of seconds or None",
            code="invalid_argument",
        )
    if timeout == 0:
        return None
    return float(timeout)


def validate_window_s(window: int, name: str = "window") -> int:
    """Validate a provider stats window in seconds."""
    if not _is_int(window) or window < 1 or window > MAX_WINDOW_S:
        raise InvalidArgumentError(
            f"{name} must be an integer between 1 and {MAX_WINDOW_S} seconds",
            code="invalid_argument",
        )
    return window


def validate_limit(limit: int, name: str = "limit") -> int:
    if not _is_int(limit) or limit < 1 or limit > 1000:
        raise InvalidArgumentError(
            f"{name} must be an integer between 1 and 1000",
            code="invalid_argument",
        )
    return limit


def validate_shell(shell: str) -> CommandShell:
    if shell not in _VALID_SHELLS:
        raise InvalidArgumentError(
            f"shell must be one of 'auto', 'sh', or 'bash', got {shell!r}",
            code="invalid_argument",
        )
    return cast(CommandShell, shell)


def _validate_strategy(strategy: str) -> RoutingStrategy:
    if strategy not in _VALID_STRATEGIES:
        raise InvalidArgumentError(
            f"strategy must be one of priority/cheapest/fastest/reliable, got {strategy!r}",
            code="invalid_argument",
        )
    return cast(RoutingStrategy, strategy)


def validate_volume_state(state: str) -> VolumeState:
    if state not in _VALID_VOLUME_STATES:
        raise InvalidArgumentError(
            f"state must be one of creating/ready/deleting/deleted, got {state!r}",
            code="invalid_argument",
        )
    return cast(VolumeState, state)


def coerce_routing(
    routing: RoutingOptions | RoutingOptionsDict | None,
) -> RoutingOptions | None:
    if routing is None:
        return None
    if isinstance(routing, RoutingOptions):
        out = routing
    elif isinstance(routing, Mapping):
        allowed = {"strategy", "providers", "region", "size_fit"}
        unknown = set(routing.keys()) - allowed
        if unknown:
            raise InvalidArgumentError(
                f"unknown routing option(s): {', '.join(sorted(str(k) for k in unknown))}",
                code="invalid_argument",
            )
        out = RoutingOptions(
            strategy=routing.get("strategy"),
            providers=routing.get("providers"),
            region=routing.get("region"),
            size_fit=routing.get("size_fit"),
        )
    else:
        raise InvalidArgumentError(
            "routing must be a RoutingOptions instance or mapping",
            code="invalid_argument",
        )

    if out.strategy is not None:
        _validate_strategy(out.strategy)
    if out.size_fit is not None and out.size_fit not in _VALID_SIZE_FITS:
        raise InvalidArgumentError(
            f"routing.size_fit must be one of demote/strict/off, got {out.size_fit!r}",
            code="invalid_argument",
        )
    return out


def coerce_network(
    network: NetworkOptions | NetworkOptionsDict | None,
) -> NetworkOptions | None:
    if network is None:
        return None
    if isinstance(network, NetworkOptions):
        egress = network.egress
    elif isinstance(network, Mapping):
        unknown = set(network.keys()) - {"egress"}
        if unknown:
            raise InvalidArgumentError(
                f"unknown network option(s): {', '.join(sorted(str(k) for k in unknown))}",
                code="invalid_argument",
            )
        egress_raw = network.get("egress")
        if egress_raw is None:
            return None
        egress = egress_raw
    else:
        raise InvalidArgumentError(
            "network must be a NetworkOptions instance or mapping",
            code="invalid_argument",
        )
    if egress not in _VALID_EGRESS:
        raise InvalidArgumentError(
            f"network.egress must be 'allow' or 'none', got {egress!r}",
            code="invalid_argument",
        )
    return NetworkOptions(egress=egress)


def coerce_portability(
    portability: PortabilityPolicy | PortabilityPolicyDict | None,
) -> PortabilityPolicy | None:
    if portability is None:
        return None
    if isinstance(portability, PortabilityPolicy):
        out = portability
    elif isinstance(portability, Mapping):
        allowed = {
            "auto_failover",
            "sync_after_exec",
            "checkpoint_before_exec",
            "max_failovers",
        }
        unknown = set(portability.keys()) - allowed
        if unknown:
            raise InvalidArgumentError(
                f"unknown portability option(s): {', '.join(sorted(str(k) for k in unknown))}",
                code="invalid_argument",
            )
        out = PortabilityPolicy(
            auto_failover=portability.get("auto_failover"),
            sync_after_exec=portability.get("sync_after_exec"),
            checkpoint_before_exec=portability.get("checkpoint_before_exec"),
            max_failovers=portability.get("max_failovers"),
        )
    else:
        raise InvalidArgumentError(
            "portability must be a PortabilityPolicy instance or mapping",
            code="invalid_argument",
        )
    for field_name, val in (
        ("auto_failover", out.auto_failover),
        ("sync_after_exec", out.sync_after_exec),
        ("checkpoint_before_exec", out.checkpoint_before_exec),
    ):
        if val is not None and not isinstance(val, bool):
            raise InvalidArgumentError(
                f"portability.{field_name} must be a boolean",
                code="invalid_argument",
            )
    if out.max_failovers is not None and (
        not _is_int(out.max_failovers) or out.max_failovers < 0 or out.max_failovers > MAX_FAILOVERS
    ):
        raise InvalidArgumentError(
            f"portability.max_failovers must be an integer between 0 and {MAX_FAILOVERS}",
            code="invalid_argument",
        )
    return out


def coerce_mounts(
    mounts: Sequence[MountRequest | MountRequestDict] | None,
) -> list[MountRequest] | None:
    if mounts is None:
        return None
    raw_mounts: Any = mounts
    if isinstance(raw_mounts, (str, bytes, bytearray)) or not isinstance(raw_mounts, Sequence):
        raise InvalidArgumentError(
            "mounts must be a sequence of MountRequest instances or mappings",
            code="invalid_argument",
        )
    allowed = {"volume_id", "path", "mode", "subpath"}
    result: list[MountRequest] = []
    for item in raw_mounts:
        if isinstance(item, MountRequest):
            if not isinstance(item.volume_id, str) or not item.volume_id:
                raise InvalidArgumentError(
                    "mount.volume_id must be a non-empty string",
                    code="invalid_argument",
                )
            req = item
        elif isinstance(item, Mapping):
            unknown = set(item.keys()) - allowed
            if unknown:
                raise InvalidArgumentError(
                    f"unknown mount option(s): {', '.join(sorted(str(k) for k in unknown))}",
                    code="invalid_argument",
                )
            vol_id = item.get("volume_id")
            if not isinstance(vol_id, str) or not vol_id:
                raise InvalidArgumentError(
                    "mount.volume_id must be a non-empty string",
                    code="invalid_argument",
                )
            req = MountRequest(
                volume_id=vol_id,
                path=item.get("path"),
                mode=item.get("mode"),
                subpath=item.get("subpath"),
            )
        else:
            raise InvalidArgumentError(
                "each mount must be a MountRequest instance or mapping",
                code="invalid_argument",
            )
        if req.path is not None and not isinstance(req.path, str):
            raise InvalidArgumentError(
                "mount.path must be a string",
                code="invalid_argument",
            )
        if req.mode is not None and req.mode not in _VALID_MOUNT_MODES:
            raise InvalidArgumentError(
                f"mount.mode must be one of rw_exclusive/ro/rw_shared, got {req.mode!r}",
                code="invalid_argument",
            )
        if req.subpath is not None and not isinstance(req.subpath, str):
            raise InvalidArgumentError(
                "mount.subpath must be a string",
                code="invalid_argument",
            )
        result.append(req)
    return result


def format_rfc3339(value: datetime | str) -> str:
    if isinstance(value, str):
        return value
    dt = (
        value.astimezone(timezone.utc)
        if value.tzinfo is not None
        else value.replace(tzinfo=timezone.utc)
    )
    return dt.isoformat().replace("+00:00", "Z")


def parse_rfc3339(value: str) -> datetime:
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _opt_str(d: Mapping[str, Any], key: str) -> str | None:
    v = d.get(key)
    return v if isinstance(v, str) and v != "" else None


def parse_sizing(raw: Mapping[str, Any]) -> Sizing:
    req_raw = raw.get("requested")
    req_map: Mapping[str, Any] = req_raw if isinstance(req_raw, Mapping) else {}
    eff = raw["effective"]
    return Sizing(
        requested=RequestedSize(
            cpu=int(req_map["cpu"]) if req_map.get("cpu") is not None else None,
            memory_mb=int(req_map["memory_mb"]) if req_map.get("memory_mb") is not None else None,
        ),
        effective=Size(cpu=int(eff["cpu"]), memory_mb=int(eff["memory_mb"])),
        source=cast(SizeSource, raw["source"]),
        fits=bool(raw["fits"]),
    )


def parse_candidate_sizing(raw: Mapping[str, Any]) -> CandidateSizing:
    eff = raw["effective"]
    return CandidateSizing(
        effective=Size(cpu=int(eff["cpu"]), memory_mb=int(eff["memory_mb"])),
        source=cast(SizeSource, raw["source"]),
        fits=bool(raw["fits"]),
    )


def _parse_sandbox_mount(raw: Mapping[str, Any]) -> SandboxMount:
    return SandboxMount(
        volume_id=str(raw["volume_id"]),
        path=str(raw["path"]),
        mode=cast(MountMode, raw["mode"]),
        lease_epoch=int(raw["lease_epoch"]),
        subpath=_opt_str(raw, "subpath"),
    )


def _parse_portability_policy(raw: Mapping[str, Any]) -> PortabilityPolicy:
    return PortabilityPolicy(
        auto_failover=bool(raw["auto_failover"]) if raw.get("auto_failover") is not None else None,
        sync_after_exec=bool(raw["sync_after_exec"])
        if raw.get("sync_after_exec") is not None
        else None,
        checkpoint_before_exec=bool(raw["checkpoint_before_exec"])
        if raw.get("checkpoint_before_exec") is not None
        else None,
        max_failovers=_opt_int(raw, "max_failovers"),
    )


def parse_sandbox_info(raw: Mapping[str, Any]) -> SandboxInfo:
    net_raw = raw.get("network")
    egress: NetworkEgress = "allow"
    if isinstance(net_raw, Mapping) and net_raw.get("egress") in _VALID_EGRESS:
        egress = cast(NetworkEgress, net_raw["egress"])

    ended_raw = _opt_str(raw, "ended_at")
    end_reason_raw = _opt_str(raw, "end_reason")
    est_cost = raw.get("est_cost_usd")
    sizing_raw = raw.get("sizing")
    port_raw = raw.get("portability")

    return SandboxInfo(
        id=str(raw["id"]),
        provider=str(raw["provider"]),
        state=cast(SandboxState, raw["state"]),
        template=str(raw["template"]),
        cpu=int(raw["cpu"]),
        memory_mb=int(raw["memory_mb"]),
        timeout_s=int(raw["timeout_s"]),
        workload_type=str(raw["workload_type"]),
        metadata=dict(raw.get("metadata") or {}),
        strategy=cast(RoutingStrategy, raw["strategy"]),
        created_at=parse_rfc3339(str(raw["created_at"])),
        updated_at=parse_rfc3339(str(raw["updated_at"])),
        expires_at=parse_rfc3339(str(raw["expires_at"])),
        network=SandboxNetwork(egress=egress),
        region=_opt_str(raw, "region"),
        routing_decision_id=_opt_str(raw, "routing_decision_id"),
        ended_at=parse_rfc3339(ended_raw) if ended_raw is not None else None,
        end_reason=cast(EndReason, end_reason_raw) if end_reason_raw is not None else None,
        est_cost_usd=float(est_cost) if est_cost is not None else None,
        sizing=parse_sizing(sizing_raw) if isinstance(sizing_raw, Mapping) else None,
        mounts=[
            _parse_sandbox_mount(m) for m in (raw.get("mounts") or []) if isinstance(m, Mapping)
        ],
        compute_generation=_opt_int(raw, "compute_generation"),
        failover_count=_opt_int(raw, "failover_count"),
        portability=_parse_portability_policy(port_raw) if isinstance(port_raw, Mapping) else None,
    )


def _parse_routing_summary(r: Mapping[str, Any]) -> RoutingSummary:
    candidates: list[RoutingCandidate] = []
    for c in r.get("candidates") or []:
        c_sizing = c.get("sizing")
        candidates.append(
            RoutingCandidate(
                provider=str(c["provider"]),
                score=float(c["score"]),
                region=_opt_str(c, "region"),
                reason=_opt_str(c, "reason"),
                sizing=parse_candidate_sizing(c_sizing) if isinstance(c_sizing, Mapping) else None,
            )
        )
    attempts: list[RoutingAttempt] = []
    for a in r.get("attempts") or []:
        ec = _opt_str(a, "error_class")
        attempts.append(
            RoutingAttempt(
                provider=str(a["provider"]),
                success=bool(a["success"]),
                latency_ms=float(a["latency_ms"]),
                region=_opt_str(a, "region"),
                error_class=cast(ErrorClass, ec) if ec is not None else None,
                error=_opt_str(a, "error"),
            )
        )
    return RoutingSummary(
        decision_id=str(r["decision_id"]),
        strategy=cast(RoutingStrategy, r["strategy"]),
        explored=bool(r["explored"]),
        candidates=candidates,
        attempts=attempts,
        router_overhead_ms=float(r["router_overhead_ms"]),
    )


def parse_routing_info(raw_response: Mapping[str, Any]) -> RoutingInfo:
    summary = _parse_routing_summary(raw_response["routing"])
    sizing_raw = raw_response.get("sizing")
    return RoutingInfo(
        decision_id=summary.decision_id,
        strategy=summary.strategy,
        provider=str(raw_response["provider"]),
        explored=summary.explored,
        candidates=summary.candidates,
        attempts=summary.attempts,
        router_overhead_ms=summary.router_overhead_ms,
        cold=bool(raw_response["cold"]),
        region=_opt_str(raw_response, "region"),
        sizing=parse_sizing(sizing_raw) if isinstance(sizing_raw, Mapping) else None,
    )


def parse_migrate_result(raw: Mapping[str, Any]) -> MigrateResult:
    return MigrateResult(
        sandbox=parse_sandbox_info(raw["sandbox"]),
        routing=_parse_routing_summary(raw["routing"]),
        previous_provider=str(raw["previous_provider"]),
        compute_generation=int(raw["compute_generation"]),
    )


def parse_recover_result(raw: Mapping[str, Any]) -> RecoverResult:
    return RecoverResult(
        sandbox=parse_sandbox_info(raw["sandbox"]),
        routing=_parse_routing_summary(raw["routing"]),
        volume_dirty=bool(raw["volume_dirty"]),
    )


def parse_exec_result(raw: Mapping[str, Any]) -> ExecResult:
    return ExecResult(
        stdout=str(raw["stdout"]),
        stderr=str(raw["stderr"]),
        exit_code=int(raw["exit_code"]),
        duration_ms=float(raw["duration_ms"]),
        stdout_truncated=bool(raw.get("stdout_truncated", False)),
        stderr_truncated=bool(raw.get("stderr_truncated", False)),
        provider=_opt_str(raw, "provider"),
        compute_generation=_opt_int(raw, "compute_generation"),
        recovered=bool(raw.get("recovered", False)),
    )


def parse_volume(raw: Mapping[str, Any]) -> Volume:
    last_synced = _opt_str(raw, "last_synced_at")
    cred = _opt_str(raw, "credential_source")
    return Volume(
        id=str(raw["id"]),
        backend=str(raw["backend"]),
        state=cast(VolumeState, raw["state"]),
        lease_epoch=int(raw["lease_epoch"]),
        dirty=bool(raw["dirty"]),
        created_at=parse_rfc3339(str(raw["created_at"])),
        updated_at=parse_rfc3339(str(raw["updated_at"])),
        name=_opt_str(raw, "name"),
        region=_opt_str(raw, "region"),
        credential_source=cast(CredentialSource, cred) if cred is not None else None,
        active_sandbox_id=_opt_str(raw, "active_sandbox_id"),
        last_synced_at=parse_rfc3339(last_synced) if last_synced is not None else None,
        last_checkpoint=_opt_str(raw, "last_checkpoint"),
        metadata=dict(raw.get("metadata") or {}),
    )


def parse_volume_checkpoint(raw: Mapping[str, Any]) -> VolumeCheckpoint:
    return VolumeCheckpoint(
        id=str(raw["id"]),
        volume_id=str(raw["volume_id"]),
        name=str(raw["name"]),
        created_at=parse_rfc3339(str(raw["created_at"])),
    )


def parse_volume_file_entry(raw: Mapping[str, Any]) -> VolumeFileEntry:
    mod = _opt_str(raw, "mod_time")
    return VolumeFileEntry(
        path=str(raw["path"]),
        is_dir=bool(raw["is_dir"]),
        size=int(raw["size"]),
        mod_time=parse_rfc3339(mod) if mod is not None else None,
    )


def parse_latency_summary(raw: Mapping[str, Any]) -> LatencySummary:
    return LatencySummary(
        count=int(raw["count"]),
        mean=float(raw["mean"]),
        p50=float(raw["p50"]),
        p95=float(raw["p95"]),
        p99=float(raw["p99"]),
    )


def parse_capabilities(raw: Mapping[str, Any]) -> Capabilities:
    return Capabilities(
        streaming_exec=bool(raw["streaming_exec"]),
        exec_env=bool(raw["exec_env"]),
        exec_cwd=bool(raw["exec_cwd"]),
        exec_timeout=bool(raw["exec_timeout"]),
        set_timeout=bool(raw["set_timeout"]),
        files=bool(raw["files"]),
        max_cpu=int(raw["max_cpu"]),
        max_memory_mb=int(raw["max_memory_mb"]),
        max_timeout_s=int(raw["max_timeout_s"]),
        egress_none=bool(raw["egress_none"]),
        host_isolated=bool(raw["host_isolated"]),
        default_template=_opt_str(raw, "default_template"),
        volume_backends=[str(b) for b in (raw.get("volume_backends") or [])],
        out_of_vm_volume_backends=[str(b) for b in (raw.get("out_of_vm_volume_backends") or [])],
    )


def parse_route_health(raw: Mapping[str, Any]) -> RouteHealth:
    until_raw = _opt_str(raw, "until")
    return RouteHealth(
        state=cast(BreakerState, raw["state"]),
        until=parse_rfc3339(until_raw) if until_raw is not None else None,
        reason=_opt_str(raw, "reason"),
    )


def parse_telemetry_counters(raw: Mapping[str, Any]) -> TelemetryCounters:
    return TelemetryCounters(
        enqueued=int(raw["enqueued"]),
        written=int(raw["written"]),
        failed=int(raw["failed"]),
        dropped=int(raw["dropped"]),
        queued=int(raw["queued"]),
    )


def parse_provider_op_stats(raw: Mapping[str, Any]) -> ProviderOpStats:
    return ProviderOpStats(
        op=cast(OpType, raw["op"]),
        count=int(raw["count"]),
        successes=int(raw["successes"]),
        user_errors=int(raw["user_errors"]),
        provider_failures=int(raw["provider_failures"]),
        command_timeouts=int(raw["command_timeouts"]),
        success_rate=float(raw["success_rate"]),
        latency_ms=parse_latency_summary(raw["latency_ms"]),
        warm_latency_ms=parse_latency_summary(raw["warm_latency_ms"]),
        errors_by_class={str(k): int(v) for k, v in (raw.get("errors_by_class") or {}).items()},
    )


def parse_provider_info(raw: Mapping[str, Any]) -> ProviderInfo:
    routing_raw = raw.get("routing")
    return ProviderInfo(
        name=str(raw["name"]),
        health=cast(ProviderHealth, raw["health"]),
        capabilities=parse_capabilities(raw["capabilities"]),
        regions=[str(r) for r in (raw.get("regions") or [])],
        stats=[parse_provider_op_stats(s) for s in (raw.get("stats") or [])],
        health_error=_opt_str(raw, "health_error"),
        routing=parse_route_health(routing_raw) if isinstance(routing_raw, Mapping) else None,
        warnings=[str(w) for w in (raw.get("warnings") or [])],
    )


def parse_providers_response(raw: Mapping[str, Any]) -> ProvidersResponse:
    tel_raw = raw.get("telemetry")
    return ProvidersResponse(
        window_s=int(raw["window_s"]),
        providers=[parse_provider_info(p) for p in (raw.get("providers") or [])],
        telemetry=parse_telemetry_counters(tel_raw) if isinstance(tel_raw, Mapping) else None,
    )


def parse_stats_report(raw: Mapping[str, Any]) -> StatsReport:
    ops = [
        OpStats(
            provider=str(o["provider"]),
            region=str(o["region"]),
            workload_type=str(o["workload_type"]),
            label=str(o["label"]),
            op=cast(OpType, o["op"]),
            count=int(o["count"]),
            successes=int(o["successes"]),
            user_errors=int(o["user_errors"]),
            provider_failures=int(o["provider_failures"]),
            command_timeouts=int(o["command_timeouts"]),
            failure_rate=float(o["failure_rate"]),
            latency_ms=parse_latency_summary(o["latency_ms"]),
            provider_overhead_ms=parse_latency_summary(o["provider_overhead_ms"]),
            errors_by_class={str(k): int(v) for k, v in (o.get("errors_by_class") or {}).items()},
            router_overhead_mean_ms=float(o["router_overhead_mean_ms"]),
        )
        for o in (raw.get("operations") or [])
    ]
    costs = [
        CostStats(
            provider=str(c["provider"]),
            region=str(c["region"]),
            workload_type=str(c["workload_type"]),
            label=str(c["label"]),
            sandboxes=int(c["sandboxes"]),
            total_cost_usd=float(c["total_cost_usd"]),
            successful_execs=int(c["successful_execs"]),
            cost_per_successful_exec_usd=(
                float(c["cost_per_successful_exec_usd"])
                if c.get("cost_per_successful_exec_usd") is not None
                else None
            ),
        )
        for c in (raw.get("cost") or [])
    ]
    cold_warm = [
        ColdWarmStats(
            provider=str(cw["provider"]),
            region=str(cw["region"]),
            workload_type=str(cw["workload_type"]),
            label=str(cw["label"]),
            op=cast(ColdWarmOp, cw["op"]),
            cold=bool(cw["cold"]),
            count=int(cw["count"]),
            latency_ms=parse_latency_summary(cw["latency_ms"]),
        )
        for cw in (raw.get("cold_warm") or [])
    ]
    strategies = [
        StrategyStats(
            strategy=cast(RoutingStrategy, s["strategy"]),
            chosen=str(s["chosen"]),
            explored=bool(s["explored"]),
            decisions=int(s["decisions"]),
            successes=int(s["successes"]),
            failovers=int(s["failovers"]),
            create_latency_ms=parse_latency_summary(s["create_latency_ms"]),
            router_overhead_mean_ms=float(s["router_overhead_mean_ms"]),
            ended_sandboxes=int(s["ended_sandboxes"]),
            total_cost_usd=float(s["total_cost_usd"]),
            successful_execs=int(s["successful_execs"]),
            cost_per_successful_exec_usd=(
                float(s["cost_per_successful_exec_usd"])
                if s.get("cost_per_successful_exec_usd") is not None
                else None
            ),
        )
        for s in (raw.get("strategies") or [])
    ]
    return StatsReport(
        since=parse_rfc3339(str(raw["since"])),
        until=parse_rfc3339(str(raw["until"])),
        group_by=[cast(GroupByDimension, g) for g in (raw.get("group_by") or [])],
        operations=ops,
        cost=costs,
        cold_warm=cold_warm,
        strategies=strategies,
    )


def parse_health_status(raw: Mapping[str, Any]) -> HealthStatus:
    return HealthStatus(status=str(raw["status"]))


def build_create_sandbox_body(
    *,
    template: str | None,
    cpu: int | None,
    memory_mb: int | None,
    timeout: int | float | None,
    env: Mapping[str, str] | None,
    metadata: Mapping[str, str] | None,
    workload_type: str | None,
    routing: RoutingOptions | None,
    network: NetworkOptions | None,
    mounts: list[MountRequest] | None = None,
    portability: PortabilityPolicy | None = None,
) -> tuple[dict[str, Any], Literal["allow", "none"] | None]:
    body: dict[str, Any] = {}
    if template is not None:
        body["template"] = template
    if cpu is not None:
        if not _is_int(cpu) or cpu < 1:
            raise InvalidArgumentError("cpu must be an integer >= 1", code="invalid_argument")
        body["cpu"] = cpu
    if memory_mb is not None:
        if not _is_int(memory_mb) or memory_mb < 128:
            raise InvalidArgumentError(
                "memory_mb must be an integer >= 128",
                code="invalid_argument",
            )
        body["memory_mb"] = memory_mb
    if timeout is not None:
        body["timeout_s"] = seconds_to_timeout_s(timeout, "timeout")
    if env:
        body["env"] = dict(env)
    if metadata:
        body["metadata"] = dict(metadata)
    if workload_type is not None:
        body["workload_type"] = workload_type
    if routing is not None:
        r_body: dict[str, Any] = {}
        if routing.strategy is not None:
            r_body["strategy"] = routing.strategy
        if routing.providers:
            r_body["providers"] = list(routing.providers)
        if routing.region is not None:
            r_body["region"] = routing.region
        if routing.size_fit is not None:
            r_body["size_fit"] = routing.size_fit
        if r_body:
            body["routing"] = r_body
    requested_egress: Literal["allow", "none"] | None = None
    if network is not None:
        requested_egress = network.egress
        body["network"] = {"egress": network.egress}
    if mounts:
        m_list: list[dict[str, Any]] = []
        for m in mounts:
            m_obj: dict[str, Any] = {"volume_id": m.volume_id}
            if m.path is not None:
                m_obj["path"] = m.path
            if m.mode is not None:
                m_obj["mode"] = m.mode
            if m.subpath is not None:
                m_obj["subpath"] = m.subpath
            m_list.append(m_obj)
        body["mounts"] = m_list
    if portability is not None:
        p_body: dict[str, Any] = {}
        if portability.auto_failover is not None:
            p_body["auto_failover"] = portability.auto_failover
        if portability.sync_after_exec is not None:
            p_body["sync_after_exec"] = portability.sync_after_exec
        if portability.checkpoint_before_exec is not None:
            p_body["checkpoint_before_exec"] = portability.checkpoint_before_exec
        if portability.max_failovers is not None:
            p_body["max_failovers"] = portability.max_failovers
        if p_body:
            body["portability"] = p_body
    return body, requested_egress


def build_exec_body(
    *,
    cmd: str,
    shell: CommandShell,
    env: Mapping[str, str] | None,
    cwd: str | None,
    timeout: int | float,
    label: str | None,
    idempotent: bool,
) -> tuple[dict[str, Any], int]:
    if not isinstance(cmd, str) or not cmd.strip():
        raise InvalidArgumentError("cmd must be a non-empty string", code="invalid_argument")
    validated_shell = validate_shell(shell)
    command_ms = seconds_to_exec_timeout_ms(timeout, "timeout")
    body: dict[str, Any] = {
        "cmd": cmd,
        "shell": validated_shell,
        "timeout_ms": command_ms,
    }
    if env:
        body["env"] = dict(env)
    if cwd is not None:
        body["cwd"] = cwd
    if label is not None:
        body["label"] = label
    if idempotent:
        body["idempotent"] = True
    return body, command_ms


def _build_placement_body(
    *,
    providers: Sequence[str] | None,
    region: str | None,
    strategy: RoutingStrategy | None,
) -> dict[str, Any]:
    body: dict[str, Any] = {}
    if providers is not None:
        body["providers"] = list(providers)
    if region is not None:
        body["region"] = region
    if strategy is not None:
        body["strategy"] = _validate_strategy(strategy)
    return body


def build_migrate_sandbox_body(
    *,
    providers: Sequence[str] | None,
    region: str | None,
    strategy: RoutingStrategy | None,
    exclude_current: bool | None,
    force: bool,
) -> dict[str, Any]:
    body = _build_placement_body(providers=providers, region=region, strategy=strategy)
    if exclude_current is not None:
        body["exclude_current"] = exclude_current
    if force:
        body["force"] = True
    return body


def build_recover_sandbox_body(
    *,
    providers: Sequence[str] | None,
    region: str | None,
    strategy: RoutingStrategy | None,
    timeout: int | float | None,
    restore_checkpoint: str | None,
) -> dict[str, Any]:
    body = _build_placement_body(providers=providers, region=region, strategy=strategy)
    if timeout is not None:
        body["timeout_s"] = seconds_to_timeout_s(timeout, "timeout")
    if restore_checkpoint is not None:
        body["restore_checkpoint"] = restore_checkpoint
    return body


def build_create_volume_body(
    *,
    name: str | None,
    backend: str | None,
    region: str | None,
    metadata: Mapping[str, str] | None,
    from_volume_id: str | None,
    from_checkpoint: str | None,
) -> dict[str, Any]:
    if from_checkpoint is not None and not from_volume_id:
        raise InvalidArgumentError(
            "from_checkpoint requires from_volume_id",
            code="invalid_argument",
        )
    body: dict[str, Any] = {}
    if name is not None:
        if len(name) > 64:
            raise InvalidArgumentError(
                "name must be at most 64 characters",
                code="invalid_argument",
            )
        body["name"] = name
    if backend is not None:
        body["backend"] = backend
    if region is not None:
        body["region"] = region
    if metadata:
        body["metadata"] = dict(metadata)
    if from_volume_id is not None:
        body["from_volume_id"] = from_volume_id
    if from_checkpoint is not None:
        body["from_checkpoint"] = from_checkpoint
    return body


def validate_checkpoint_name(name: str) -> str:
    if not isinstance(name, str) or not name or len(name) > 64:
        raise InvalidArgumentError(
            "name must be a non-empty string of at most 64 characters",
            code="invalid_argument",
        )
    return name
