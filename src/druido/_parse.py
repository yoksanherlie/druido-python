from __future__ import annotations

import math
from collections.abc import Mapping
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
    EndReason,
    ErrorClass,
    ExecResult,
    GroupByDimension,
    HealthStatus,
    LatencySummary,
    NetworkEgress,
    NetworkOptions,
    NetworkOptionsDict,
    OpStats,
    OpType,
    ProviderHealth,
    ProviderInfo,
    ProviderOpStats,
    ProvidersResponse,
    RequestedSize,
    RouteHealth,
    RoutingAttempt,
    RoutingCandidate,
    RoutingInfo,
    RoutingOptions,
    RoutingOptionsDict,
    RoutingStrategy,
    SandboxInfo,
    SandboxNetwork,
    SandboxState,
    Size,
    SizeSource,
    Sizing,
    StatsReport,
    StrategyStats,
    TelemetryCounters,
)

MAX_EXEC_TIMEOUT_S = 24 * 60 * 60
NO_LIMIT_EXEC_TIMEOUT_MS = MAX_EXEC_TIMEOUT_S * 1000
MAX_WINDOW_S = 31_622_400

_VALID_STRATEGIES: frozenset[str] = frozenset({"priority", "cheapest", "fastest", "reliable"})
_VALID_SIZE_FITS: frozenset[str] = frozenset({"demote", "strict", "off"})
_VALID_EGRESS: frozenset[str] = frozenset({"allow", "none"})
_VALID_SHELLS: frozenset[str] = frozenset({"sh", "bash", "auto"})


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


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
    if (
        isinstance(window, bool)
        or not isinstance(window, int)
        or window < 1
        or window > MAX_WINDOW_S
    ):
        raise InvalidArgumentError(
            f"{name} must be an integer between 1 and {MAX_WINDOW_S} seconds",
            code="invalid_argument",
        )
    return window


def validate_shell(shell: str) -> CommandShell:
    if shell not in _VALID_SHELLS:
        raise InvalidArgumentError(
            f"shell must be one of 'auto', 'sh', or 'bash', got {shell!r}",
            code="invalid_argument",
        )
    return cast(CommandShell, shell)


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

    if out.strategy is not None and out.strategy not in _VALID_STRATEGIES:
        raise InvalidArgumentError(
            f"routing.strategy must be one of priority/cheapest/fastest/reliable, got {out.strategy!r}",
            code="invalid_argument",
        )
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


def parse_sandbox_info(raw: Mapping[str, Any]) -> SandboxInfo:
    net_raw = raw.get("network")
    egress: NetworkEgress = "allow"
    if isinstance(net_raw, Mapping) and net_raw.get("egress") in _VALID_EGRESS:
        egress = cast(NetworkEgress, net_raw["egress"])

    ended_raw = _opt_str(raw, "ended_at")
    end_reason_raw = _opt_str(raw, "end_reason")
    est_cost = raw.get("est_cost_usd")
    sizing_raw = raw.get("sizing")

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
    )


def parse_routing_info(raw_response: Mapping[str, Any]) -> RoutingInfo:
    r = raw_response["routing"]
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
    sizing_raw = raw_response.get("sizing")
    return RoutingInfo(
        decision_id=str(r["decision_id"]),
        strategy=cast(RoutingStrategy, r["strategy"]),
        provider=str(raw_response["provider"]),
        explored=bool(r["explored"]),
        candidates=candidates,
        attempts=attempts,
        router_overhead_ms=float(r["router_overhead_ms"]),
        cold=bool(raw_response["cold"]),
        region=_opt_str(raw_response, "region"),
        sizing=parse_sizing(sizing_raw) if isinstance(sizing_raw, Mapping) else None,
    )


def parse_exec_result(raw: Mapping[str, Any]) -> ExecResult:
    return ExecResult(
        stdout=str(raw["stdout"]),
        stderr=str(raw["stderr"]),
        exit_code=int(raw["exit_code"]),
        duration_ms=float(raw["duration_ms"]),
        stdout_truncated=bool(raw.get("stdout_truncated", False)),
        stderr_truncated=bool(raw.get("stderr_truncated", False)),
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
) -> tuple[dict[str, Any], Literal["allow", "none"] | None]:
    body: dict[str, Any] = {}
    if template is not None:
        body["template"] = template
    if cpu is not None:
        if isinstance(cpu, bool) or not isinstance(cpu, int) or cpu < 1:
            raise InvalidArgumentError("cpu must be an integer >= 1", code="invalid_argument")
        body["cpu"] = cpu
    if memory_mb is not None:
        if isinstance(memory_mb, bool) or not isinstance(memory_mb, int) or memory_mb < 128:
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
    return body, requested_egress
