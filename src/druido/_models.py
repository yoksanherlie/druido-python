from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, TypedDict

# ---------------------------------------------------------------------------
# OpenAPI Literal Unions (verified against spec/openapi.yaml by test_spec_check.py)
# ---------------------------------------------------------------------------

ErrorClass = Literal["provider_error", "timeout", "router_error", "user_error"]

ServerErrorCode = Literal[
    "not_found",
    "sandbox_not_found",
    "invalid_argument",
    "unauthorized",
    "conflict",
    "unsupported",
    "timeout",
    "command_timeout",
    "template_unavailable",
    "provider_error",
    "no_candidates",
    "volume_not_found",
    "volume_attached",
    "volume_dirty",
    "compute_lost_recovered",
    "mount_failed",
    "internal",
    "canceled",
]

ErrorCode = Literal[
    "not_found",
    "sandbox_not_found",
    "invalid_argument",
    "unauthorized",
    "conflict",
    "unsupported",
    "timeout",
    "command_timeout",
    "template_unavailable",
    "provider_error",
    "no_candidates",
    "volume_not_found",
    "volume_attached",
    "volume_dirty",
    "compute_lost_recovered",
    "mount_failed",
    "internal",
    "canceled",
    "request_timeout",
    "network_error",
    "stream_error",
    "exit_code",
]

RoutingStrategy = Literal["priority", "cheapest", "fastest", "reliable"]
SandboxState = Literal["running", "stopped", "ended"]
SizeFit = Literal["demote", "strict", "off"]
SizeSource = Literal["request", "provider", "config", "assumed"]
NetworkEgress = Literal["allow", "none"]
EndReason = Literal["deleted", "expired", "unreachable", "lost", "migrated"]
CommandShell = Literal["sh", "bash", "auto"]
OpType = Literal[
    "create",
    "exec",
    "read_file",
    "write_file",
    "set_timeout",
    "status",
    "destroy",
    "volume_create",
    "volume_delete",
    "volume_mount",
    "volume_sync",
    "sandbox_migrate",
    "sandbox_failover",
]
VolumeState = Literal["creating", "ready", "deleting", "deleted"]
MountMode = Literal["rw_exclusive", "ro", "rw_shared"]
CredentialSource = Literal["managed", "byok"]
ColdWarmOp = Literal["create", "exec"]
GroupByDimension = Literal["provider", "region", "workload_type", "label"]
ProviderHealth = Literal["ok", "error", "unknown"]
BreakerState = Literal["closed", "open", "half_open"]

DEFAULT_COMMAND_SHELL: CommandShell = "auto"

# ---------------------------------------------------------------------------
# Request Option Types (dataclasses + TypedDict alternatives)
# ---------------------------------------------------------------------------


class RoutingOptionsDict(TypedDict, total=False):
    strategy: RoutingStrategy
    providers: Sequence[str]
    region: str
    size_fit: SizeFit


@dataclass(frozen=True, slots=True)
class RoutingOptions:
    """Routing preferences for sandbox creation."""

    strategy: RoutingStrategy | None = None
    providers: Sequence[str] | None = None
    region: str | None = None
    size_fit: SizeFit | None = None


class NetworkOptionsDict(TypedDict, total=False):
    egress: NetworkEgress


@dataclass(frozen=True, slots=True)
class NetworkOptions:
    """Outbound network policy for a sandbox."""

    egress: NetworkEgress = "allow"


class PortabilityPolicyDict(TypedDict, total=False):
    auto_failover: bool
    sync_after_exec: bool
    checkpoint_before_exec: bool
    max_failovers: int


@dataclass(frozen=True, slots=True)
class PortabilityPolicy:
    """Automatic failover, flush-barrier, and pre-exec checkpoint policy."""

    auto_failover: bool | None = None
    sync_after_exec: bool | None = None
    checkpoint_before_exec: bool | None = None
    max_failovers: int | None = None


class _MountRequestRequired(TypedDict):
    volume_id: str


class MountRequestDict(_MountRequestRequired, total=False):
    path: str
    mode: MountMode
    subpath: str


@dataclass(frozen=True, slots=True)
class MountRequest:
    """Volume mount specification passed to ``sandboxes.create()``."""

    volume_id: str
    path: str | None = None
    mode: MountMode | None = None
    subpath: str | None = None


@dataclass(frozen=True, slots=True)
class SandboxMount:
    """Active volume attachment echoed on a sandbox record."""

    volume_id: str
    path: str
    mode: MountMode
    lease_epoch: int
    subpath: str | None = None


@dataclass(frozen=True, slots=True)
class RecoveryDetails:
    """Structured recovery metadata carried by ``ComputeLostRecoveredError``."""

    recovered: bool
    provider: str
    compute_generation: int
    volume_dirty: bool
    partial_stdout: str | None = None
    partial_stderr: str | None = None


# ---------------------------------------------------------------------------
# Sandbox, Sizing & Routing Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Size:
    """Sandbox compute resources."""

    cpu: int
    memory_mb: int


@dataclass(frozen=True, slots=True)
class RequestedSize:
    """Dimensions explicitly requested by the caller (unset ones use server defaults)."""

    cpu: int | None = None
    memory_mb: int | None = None


@dataclass(frozen=True, slots=True)
class Sizing:
    """Requested vs effective sandbox size."""

    requested: RequestedSize
    effective: Size
    source: SizeSource
    fits: bool


@dataclass(frozen=True, slots=True)
class CandidateSizing:
    """Effective size a candidate provider would grant."""

    effective: Size
    source: SizeSource
    fits: bool


@dataclass(frozen=True, slots=True)
class SandboxNetwork:
    """Effective outbound network policy echoed by the server."""

    egress: NetworkEgress


@dataclass(frozen=True, slots=True)
class SandboxInfo:
    """Full metadata record for a sandbox."""

    id: str
    provider: str
    state: SandboxState
    template: str
    cpu: int
    memory_mb: int
    timeout_s: int
    workload_type: str
    metadata: dict[str, str]
    strategy: RoutingStrategy
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    network: SandboxNetwork
    region: str | None = None
    routing_decision_id: str | None = None
    ended_at: datetime | None = None
    end_reason: EndReason | None = None
    est_cost_usd: float | None = None
    sizing: Sizing | None = None
    mounts: list[SandboxMount] = field(default_factory=list)
    compute_generation: int | None = None
    failover_count: int | None = None
    portability: PortabilityPolicy | None = None


@dataclass(frozen=True, slots=True)
class RoutingCandidate:
    """One candidate provider considered by the router, best first."""

    provider: str
    score: float
    region: str | None = None
    reason: str | None = None
    sizing: CandidateSizing | None = None


@dataclass(frozen=True, slots=True)
class RoutingAttempt:
    """One create attempt recorded during failover."""

    provider: str
    success: bool
    latency_ms: float
    region: str | None = None
    error_class: ErrorClass | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class RoutingInfo:
    """Routing decision summary attached to a newly created sandbox."""

    decision_id: str
    strategy: RoutingStrategy
    provider: str
    explored: bool
    candidates: list[RoutingCandidate]
    attempts: list[RoutingAttempt]
    router_overhead_ms: float
    cold: bool
    region: str | None = None
    sizing: Sizing | None = None


@dataclass(frozen=True, slots=True)
class RoutingSummary:
    """Routing decision summary returned by migrate and recover operations."""

    decision_id: str
    strategy: RoutingStrategy
    explored: bool
    candidates: list[RoutingCandidate]
    attempts: list[RoutingAttempt]
    router_overhead_ms: float


@dataclass(frozen=True, slots=True)
class MigrateResult:
    """Response from ``POST /v1/sandboxes/{id}/migrate``."""

    sandbox: SandboxInfo
    routing: RoutingSummary
    previous_provider: str
    compute_generation: int


@dataclass(frozen=True, slots=True)
class RecoverResult:
    """Response from ``POST /v1/sandboxes/{id}/recover``."""

    sandbox: SandboxInfo
    routing: RoutingSummary
    volume_dirty: bool


# ---------------------------------------------------------------------------
# Exec Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ExecResult:
    """Result of running a command in a sandbox."""

    stdout: str
    stderr: str
    exit_code: int
    duration_ms: float
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    provider: str | None = None
    compute_generation: int | None = None
    recovered: bool = False


@dataclass(frozen=True, slots=True)
class ExecMigratedEvent:
    """Payload of the ``migrated`` SSE event emitted when idle-loss failover succeeds."""

    previous_provider: str
    provider: str
    compute_generation: int


@dataclass(frozen=True, slots=True)
class ExecRetryEvent:
    """Payload of the ``retry`` SSE event emitted before replaying an idempotent exec."""

    reason: str
    previous_provider: str
    provider: str
    compute_generation: int
    checkpoint_restored: bool


@dataclass(frozen=True, slots=True)
class Volume:
    """Durable volume record returned by ``/v1/volumes`` endpoints."""

    id: str
    backend: str
    state: VolumeState
    lease_epoch: int
    dirty: bool
    created_at: datetime
    updated_at: datetime
    name: str | None = None
    region: str | None = None
    credential_source: CredentialSource | None = None
    active_sandbox_id: str | None = None
    last_synced_at: datetime | None = None
    last_checkpoint: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class VolumeCheckpoint:
    """Immutable named snapshot of a volume."""

    id: str
    volume_id: str
    name: str
    created_at: datetime


@dataclass(frozen=True, slots=True)
class VolumeFileEntry:
    """Directory entry returned by ``GET /v1/volumes/{id}/files``."""

    path: str
    is_dir: bool
    size: int
    mod_time: datetime | None = None


# ---------------------------------------------------------------------------
# Providers Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Capabilities:
    """Feature capabilities reported for a configured provider."""

    streaming_exec: bool
    exec_env: bool
    exec_cwd: bool
    exec_timeout: bool
    set_timeout: bool
    files: bool
    max_cpu: int
    max_memory_mb: int
    max_timeout_s: int
    egress_none: bool
    host_isolated: bool
    default_template: str | None = None
    volume_backends: list[str] = field(default_factory=list)
    out_of_vm_volume_backends: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class LatencySummary:
    """Latency summary in milliseconds over successful operations."""

    count: int
    mean: float
    p50: float
    p95: float
    p99: float


@dataclass(frozen=True, slots=True)
class ProviderOpStats:
    """Rolling per-operation stats for one provider."""

    op: OpType
    count: int
    successes: int
    user_errors: int
    provider_failures: int
    command_timeouts: int
    success_rate: float
    latency_ms: LatencySummary
    warm_latency_ms: LatencySummary
    errors_by_class: dict[str, int]


@dataclass(frozen=True, slots=True)
class RouteHealth:
    """Router circuit-breaker state for a provider."""

    state: BreakerState
    until: datetime | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class TelemetryCounters:
    """Cumulative counters of the server's operation recorder."""

    enqueued: int
    written: int
    failed: int
    dropped: int
    queued: int


@dataclass(frozen=True, slots=True)
class ProviderInfo:
    """Configured provider status, capabilities, breaker state, and rolling stats."""

    name: str
    health: ProviderHealth
    capabilities: Capabilities
    regions: list[str]
    stats: list[ProviderOpStats]
    health_error: str | None = None
    routing: RouteHealth | None = None
    warnings: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ProvidersResponse:
    """Response from ``GET /v1/providers``."""

    window_s: int
    providers: list[ProviderInfo]
    telemetry: TelemetryCounters | None = None


# ---------------------------------------------------------------------------
# Stats Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OpStats:
    """Latency and failure rate analytics for one operation group."""

    provider: str
    region: str
    workload_type: str
    label: str
    op: OpType
    count: int
    successes: int
    user_errors: int
    provider_failures: int
    command_timeouts: int
    failure_rate: float
    latency_ms: LatencySummary
    provider_overhead_ms: LatencySummary
    errors_by_class: dict[str, int]
    router_overhead_mean_ms: float


@dataclass(frozen=True, slots=True)
class CostStats:
    """Cost per successful exec analytics for one group."""

    provider: str
    region: str
    workload_type: str
    label: str
    sandboxes: int
    total_cost_usd: float
    successful_execs: int
    cost_per_successful_exec_usd: float | None


@dataclass(frozen=True, slots=True)
class ColdWarmStats:
    """Cold vs warm latency breakdown for successful creates and execs."""

    provider: str
    region: str
    workload_type: str
    label: str
    op: ColdWarmOp
    cold: bool
    count: int
    latency_ms: LatencySummary


@dataclass(frozen=True, slots=True)
class StrategyStats:
    """Routing outcomes and cost breakdown per strategy."""

    strategy: RoutingStrategy
    chosen: str
    explored: bool
    decisions: int
    successes: int
    failovers: int
    create_latency_ms: LatencySummary
    router_overhead_mean_ms: float
    ended_sandboxes: int
    total_cost_usd: float
    successful_execs: int
    cost_per_successful_exec_usd: float | None


@dataclass(frozen=True, slots=True)
class StatsReport:
    """Analytics report from ``GET /v1/stats``."""

    since: datetime
    until: datetime
    group_by: list[GroupByDimension]
    operations: list[OpStats]
    cost: list[CostStats]
    cold_warm: list[ColdWarmStats]
    strategies: list[StrategyStats]


# ---------------------------------------------------------------------------
# Health Model
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HealthStatus:
    """Response from ``GET /healthz``."""

    status: str
