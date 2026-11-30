"""Offline contract tests verifying Python SDK types match spec/openapi.yaml."""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path
from typing import Any, get_args

import yaml

from druido._errors import SERVER_ERROR_CODE_MAP
from druido._models import (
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
    LatencySummary,
    NetworkEgress,
    OpStats,
    OpType,
    ProviderHealth,
    ProviderInfo,
    ProviderOpStats,
    RouteHealth,
    RoutingAttempt,
    RoutingCandidate,
    RoutingInfo,
    RoutingStrategy,
    SandboxInfo,
    SandboxState,
    ServerErrorCode,
    SizeFit,
    SizeSource,
    Sizing,
    StatsReport,
    StrategyStats,
    TelemetryCounters,
)

SPEC_PATH = Path(__file__).resolve().parent.parent / "spec" / "openapi.yaml"


def _load_spec() -> dict[str, Any]:
    with SPEC_PATH.open("r", encoding="utf-8") as fh:
        # BaseLoader avoids YAML 1.1 coercing unquoted `off` to False (OpenAPI 3.1 uses YAML 1.2).
        data = yaml.load(fh, Loader=yaml.BaseLoader)
    assert isinstance(data, dict)
    return data


def _schema_props(schemas: dict[str, Any], name: str) -> set[str]:
    schema = schemas[name]
    props: set[str] = set()
    if "properties" in schema:
        props.update(schema["properties"].keys())
    for item in schema.get("allOf", []):
        if "$ref" in item:
            ref_name = item["$ref"].rsplit("/", 1)[-1]
            props.update(_schema_props(schemas, ref_name))
        elif "properties" in item:
            props.update(item["properties"].keys())
    return props


def _dc_fields(cls: type[Any]) -> set[str]:
    return {f.name for f in fields(cls)}


def test_openapi_enums_match_literal_types() -> None:
    spec = _load_spec()
    schemas = spec["components"]["schemas"]

    assert set(get_args(ErrorClass)) == set(schemas["ErrorClass"]["enum"])
    assert set(get_args(ServerErrorCode)) == set(
        schemas["Error"]["properties"]["error"]["properties"]["code"]["enum"]
    )
    assert set(SERVER_ERROR_CODE_MAP.keys()) == set(get_args(ServerErrorCode))

    assert set(get_args(RoutingStrategy)) == set(schemas["Strategy"]["enum"])
    assert set(get_args(SandboxState)) == set(schemas["SandboxState"]["enum"])
    assert set(get_args(SizeFit)) == set(schemas["SizeFit"]["enum"])
    assert set(get_args(SizeSource)) == set(schemas["SizeSource"]["enum"])
    assert set(get_args(NetworkEgress)) == set(schemas["Egress"]["enum"])
    assert set(get_args(EndReason)) == set(schemas["Sandbox"]["properties"]["end_reason"]["enum"])
    assert set(get_args(CommandShell)) == set(schemas["ExecRequest"]["properties"]["shell"]["enum"])
    assert set(get_args(OpType)) == set(schemas["OpType"]["enum"])
    assert set(get_args(ColdWarmOp)) == set(
        schemas["ColdWarmStats"]["allOf"][1]["properties"]["op"]["enum"]
    )
    assert set(get_args(GroupByDimension)) == set(
        schemas["StatsReport"]["properties"]["group_by"]["items"]["enum"]
    )
    assert set(get_args(ProviderHealth)) == set(
        schemas["ProviderInfo"]["properties"]["health"]["enum"]
    )
    assert set(get_args(BreakerState)) == set(schemas["RouteHealth"]["properties"]["state"]["enum"])


def test_openapi_object_schemas_match_dataclasses() -> None:
    spec = _load_spec()
    schemas = spec["components"]["schemas"]

    assert _dc_fields(SandboxInfo) == _schema_props(schemas, "Sandbox")
    assert _dc_fields(Sizing) == _schema_props(schemas, "Sizing")
    assert _dc_fields(CandidateSizing) == _schema_props(schemas, "CandidateSizing")
    assert _dc_fields(RoutingCandidate) == _schema_props(schemas, "Candidate")
    assert _dc_fields(RoutingAttempt) == _schema_props(schemas, "Attempt")
    assert _dc_fields(RoutingInfo) - {"provider", "region", "cold", "sizing"} == _schema_props(
        schemas, "RoutingSummary"
    )
    assert _dc_fields(ExecResult) == _schema_props(schemas, "ExecResult")
    assert _dc_fields(Capabilities) == _schema_props(schemas, "Capabilities")
    assert _dc_fields(LatencySummary) == _schema_props(schemas, "LatencySummary")
    assert _dc_fields(ProviderOpStats) == _schema_props(schemas, "ProviderOpStats")
    assert _dc_fields(RouteHealth) == _schema_props(schemas, "RouteHealth")
    assert _dc_fields(TelemetryCounters) == _schema_props(schemas, "TelemetryCounters")
    assert _dc_fields(ProviderInfo) == _schema_props(schemas, "ProviderInfo")
    assert _dc_fields(OpStats) == _schema_props(schemas, "OpStats")
    assert _dc_fields(CostStats) == _schema_props(schemas, "CostStats")
    assert _dc_fields(ColdWarmStats) == _schema_props(schemas, "ColdWarmStats")
    assert _dc_fields(StrategyStats) == _schema_props(schemas, "StrategyStats")
    assert _dc_fields(StatsReport) == _schema_props(schemas, "StatsReport")
