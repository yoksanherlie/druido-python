from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from druido import (
    APIConnectionError,
    AuthenticationError,
    CommandExitError,
    CommandTimeoutError,
    ConflictError,
    Druido,
    DruidoError,
    DruidoTimeoutError,
    InvalidArgumentError,
    NetworkOptions,
    RoutingOptions,
    SandboxFileNotFoundError,
    SandboxNotFoundError,
    StreamError,
)


def _sandbox_payload(**overrides: Any) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    base: dict[str, Any] = {
        "id": "sbx_abc123",
        "provider": "docker",
        "region": "us-east",
        "state": "running",
        "template": "base",
        "cpu": 2,
        "memory_mb": 1024,
        "timeout_s": 300,
        "workload_type": "default",
        "metadata": {"env": "test"},
        "strategy": "priority",
        "routing_decision_id": "dec_1",
        "created_at": now.isoformat().replace("+00:00", "Z"),
        "updated_at": now.isoformat().replace("+00:00", "Z"),
        "expires_at": (now + timedelta(seconds=300)).isoformat().replace("+00:00", "Z"),
        "network": {"egress": "allow"},
        "sizing": {
            "requested": {"cpu": 2},
            "effective": {"cpu": 2, "memory_mb": 1024},
            "source": "request",
            "fits": True,
        },
    }
    base.update(overrides)
    return base


def _create_payload(**overrides: Any) -> dict[str, Any]:
    payload = _sandbox_payload(**overrides)
    payload.setdefault("cold", False)
    payload.setdefault(
        "routing",
        {
            "decision_id": "dec_1",
            "strategy": "priority",
            "explored": False,
            "candidates": [
                {
                    "provider": "docker",
                    "score": -1.0,
                    "sizing": {
                        "effective": {"cpu": 2, "memory_mb": 1024},
                        "source": "request",
                        "fits": True,
                    },
                }
            ],
            "attempts": [{"provider": "docker", "success": True, "latency_ms": 42.5}],
            "router_overhead_ms": 1.2,
        },
    )
    return payload


def test_config_requires_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DRUIDO_API_KEY", raising=False)
    with pytest.raises(AuthenticationError):
        Druido()


def test_config_reads_env_and_strips_trailing_slash(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DRUIDO_API_KEY", "drd_from_env")
    monkeypatch.setenv("DRUIDO_BASE_URL", "https://api.example.com///")

    seen: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return httpx.Response(200, json={"status": "ok"})

    with Druido(transport=httpx.MockTransport(handler)) as client:
        h = client.health()
        assert h.status == "ok"

    assert len(seen) == 1
    assert str(seen[0].url) == "https://api.example.com/healthz"
    assert "Authorization" not in seen[0].headers


def test_create_uses_default_routing_and_plain_seconds_timeout() -> None:
    captured_body: dict[str, Any] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            captured_body.update(json.loads(req.content))
            return httpx.Response(201, json=_create_payload(timeout_s=121))
        if req.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(
        api_key="drd_test",
        base_url="http://druido.local",
        default_routing=RoutingOptions(strategy="cheapest", providers=["docker", "e2b"]),
        default_workload_type="eval",
        transport=httpx.MockTransport(handler),
    ) as client:
        with client.sandboxes.create(
            "python:3.12",
            cpu=2,
            memory_mb=1024,
            timeout=120.2,
            env={"A": "1"},
            metadata={"k": "v"},
        ) as sb:
            assert sb.id == "sbx_abc123"
            assert sb.provider == "docker"
            assert sb.region == "us-east"
            assert sb.routing is not None
            assert sb.routing.decision_id == "dec_1"
            assert sb.routing.sizing is not None
            assert sb.routing.sizing.fits is True

    assert captured_body == {
        "template": "python:3.12",
        "cpu": 2,
        "memory_mb": 1024,
        "timeout_s": 121,
        "env": {"A": "1"},
        "metadata": {"k": "v"},
        "workload_type": "eval",
        "routing": {"strategy": "cheapest", "providers": ["docker", "e2b"]},
    }


def test_create_fail_closed_on_ignored_egress_none() -> None:
    deleted: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            # Simulate an older server that ignored network.egress="none".
            return httpx.Response(201, json=_create_payload(network={"egress": "allow"}))
        if req.method == "DELETE":
            deleted.append(req.url.path)
            return httpx.Response(204)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(DruidoError) as exc_info:
            client.sandboxes.create(network=NetworkOptions(egress="none"))
        assert exc_info.value.code == "unsupported"

    assert deleted == ["/v1/sandboxes/sbx_abc123"]


def test_connect_rejects_ended_and_extends_only_when_longer() -> None:
    timeout_calls: list[dict[str, Any]] = []
    current_state = "running"
    remaining_s = 60

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/sandboxes/sbx_1":
            now = datetime.now(timezone.utc)
            return httpx.Response(
                200,
                json=_sandbox_payload(
                    id="sbx_1",
                    state=current_state,
                    expires_at=(now + timedelta(seconds=remaining_s))
                    .isoformat()
                    .replace("+00:00", "Z"),
                ),
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_1/timeout":
            body = json.loads(req.content)
            timeout_calls.append(body)
            return httpx.Response(
                200, json=_sandbox_payload(id="sbx_1", timeout_s=body["timeout_s"])
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        # Shorter than remaining -> should NOT call set_timeout.
        sb = client.sandboxes.connect("sbx_1", timeout=30)
        assert sb.id == "sbx_1"
        assert sb.routing is None
        assert timeout_calls == []

        # Longer than remaining -> calls set_timeout.
        client.sandboxes.connect("sbx_1", timeout=300)
        assert timeout_calls == [{"timeout_s": 300}]

        # Ended sandbox -> raises SandboxNotFoundError.
        current_state = "ended"
        with pytest.raises(SandboxNotFoundError):
            client.sandboxes.connect("sbx_1")


def test_exec_json_check_false_default_and_check_true() -> None:
    seen_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload())
        if req.url.path == "/v1/sandboxes/sbx_abc123/exec":
            seen_bodies.append(json.loads(req.content))
            return httpx.Response(
                200,
                json={
                    "stdout": "partial\n",
                    "stderr": "fail\n",
                    "exit_code": 3,
                    "duration_ms": 15.0,
                    "stdout_truncated": True,
                },
                headers={"X-Request-Id": "req_json_exit"},
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = client.sandboxes.create()

        # Default check=False returns ExecResult even for non-zero exit.
        res = sb.exec("exit 3", timeout=1.5, cwd="/tmp", env={"X": "1"}, label="step-1")
        assert res.exit_code == 3
        assert res.stdout == "partial\n"
        assert res.stderr == "fail\n"
        assert res.stdout_truncated is True
        assert seen_bodies[0] == {
            "cmd": "exit 3",
            "shell": "auto",
            "timeout_ms": 1500,
            "cwd": "/tmp",
            "env": {"X": "1"},
            "label": "step-1",
        }

        # check=True raises CommandExitError carrying all result fields and request_id.
        with pytest.raises(CommandExitError) as exc_info:
            sb.exec("exit 3", timeout=0, check=True)
        assert exc_info.value.exit_code == 3
        assert exc_info.value.stdout == "partial\n"
        assert exc_info.value.stdout_truncated is True
        assert exc_info.value.request_id == "req_json_exit"
        assert seen_bodies[1]["timeout_ms"] == 86_400_000


def test_exec_sse_streaming_and_callback_exception_propagation() -> None:
    sse_ok = (
        b": keepalive\n"
        b'event: stdout\ndata: {"data":"hello "}\n\n'
        b'event: stderr\ndata: {"data":"warn\\n"}\n\n'
        b'event: stdout\ndata: {"data":"world\\n"}\n\n'
        b'event: exit\ndata: {"exit_code":0,"duration_ms":21.5}\n\n'
    )
    sse_nonzero = (
        b'event: stdout\ndata: {"data":"oops\\n"}\n\n'
        b'event: exit\ndata: {"exit_code":5,"duration_ms":9.0}\n\n'
    )
    sse_err = (
        b"event: error\n"
        b'data: {"error":{"code":"command_timeout","message":"timed out","class":"user_error"}}\n\n'
    )
    sse_truncated = b'event: stdout\ndata: {"data":"hi"}\n\n'
    mode = {"val": "ok"}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload())
        if req.url.path == "/v1/sandboxes/sbx_abc123/exec":
            assert req.headers["Accept"] == "text/event-stream"
            body = {
                "ok": sse_ok,
                "nonzero": sse_nonzero,
                "err": sse_err,
                "trunc": sse_truncated,
            }[mode["val"]]
            return httpx.Response(
                200,
                content=body,
                headers={"Content-Type": "text/event-stream", "X-Request-Id": "req_sse"},
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = client.sandboxes.create()

        out: list[str] = []
        err: list[str] = []
        res = sb.exec("echo hi", on_stdout=out.append, on_stderr=err.append)
        assert out == ["hello ", "world\n"]
        assert err == ["warn\n"]
        assert res.stdout == "hello world\n"
        assert res.stderr == "warn\n"
        assert res.exit_code == 0

        # Non-zero SSE exit with check=True populates CommandExitError.request_id.
        mode["val"] = "nonzero"
        with pytest.raises(CommandExitError) as sse_exit_err:
            sb.exec("exit 5", on_stdout=out.append, check=True)
        assert sse_exit_err.value.exit_code == 5
        assert sse_exit_err.value.request_id == "req_sse"

        # User callback error propagates unwrapped.
        mode["val"] = "ok"

        class BoomError(RuntimeError):
            pass

        def bad_cb(_chunk: str) -> None:
            raise BoomError("caller failed")

        with pytest.raises(BoomError, match="caller failed"):
            sb.exec("echo hi", on_stdout=bad_cb)

        # SSE error event maps to CommandTimeoutError.
        mode["val"] = "err"
        with pytest.raises(CommandTimeoutError) as t_err:
            sb.exec("sleep 10", on_stdout=out.append)
        assert t_err.value.request_id == "req_sse"

        # Premature EOF without exit/error event raises StreamError.
        mode["val"] = "trunc"
        with pytest.raises(StreamError):
            sb.exec("echo hi", on_stdout=out.append)


def test_files_read_write_and_stream() -> None:
    store: dict[str, bytes] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload())
        if req.url.path == "/v1/sandboxes/sbx_abc123/files":
            p = req.url.params["path"]
            if req.method == "PUT":
                store[p] = req.read()
                return httpx.Response(204)
            if req.method == "GET":
                if p not in store:
                    return httpx.Response(
                        404,
                        json={
                            "error": {
                                "code": "not_found",
                                "message": "missing",
                                "class": "user_error",
                            }
                        },
                    )
                return httpx.Response(
                    200,
                    content=store[p],
                    headers={"Content-Type": "application/octet-stream"},
                )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = client.sandboxes.create()
        sb.files.write("/tmp/a.txt", "héllo")
        assert sb.files.read_text("/tmp/a.txt") == "héllo"

        sb.files.write("/tmp/b.bin", io.BytesIO(b"\x00\x01\xff"))
        assert sb.files.read_bytes("/tmp/b.bin") == b"\x00\x01\xff"

        sb.files.write("/tmp/c.bin", (b for b in [b"ab", b"cd"]))
        with sb.files.stream("/tmp/c.bin") as chunks:
            assert b"".join(chunks) == b"abcd"

        with pytest.raises(SandboxFileNotFoundError):
            sb.files.read_text("/nope")


def test_retries_only_idempotent_gets() -> None:
    calls = {"get": 0, "post": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/sandboxes":
            calls["get"] += 1
            if calls["get"] == 1:
                raise httpx.ConnectError("transient")
            return httpx.Response(200, json={"sandboxes": [_sandbox_payload()]})
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            calls["post"] += 1
            raise httpx.ConnectError("never retry post")
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", retries=2, transport=httpx.MockTransport(handler)) as client:
        sandboxes = client.sandboxes.list()
        assert len(sandboxes) == 1
        assert calls["get"] == 2

        with pytest.raises(APIConnectionError):
            client.sandboxes.create()
        assert calls["post"] == 1


def test_providers_and_stats_including_empty_group_by() -> None:
    seen_stats_query: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/providers":
            assert req.url.params["window_s"] == "600"
            return httpx.Response(
                200,
                json={
                    "window_s": 600,
                    "providers": [
                        {
                            "name": "docker",
                            "health": "ok",
                            "capabilities": {
                                "streaming_exec": True,
                                "exec_env": True,
                                "exec_cwd": True,
                                "exec_timeout": True,
                                "set_timeout": True,
                                "files": True,
                                "default_template": "python:3.12-slim",
                                "max_cpu": 0,
                                "max_memory_mb": 0,
                                "max_timeout_s": 0,
                                "egress_none": True,
                                "host_isolated": True,
                            },
                            "regions": [],
                            "routing": {"state": "closed"},
                            "stats": [],
                            "warnings": [],
                        }
                    ],
                    "telemetry": {
                        "enqueued": 10,
                        "written": 10,
                        "failed": 0,
                        "dropped": 0,
                        "queued": 0,
                    },
                },
            )
        if req.url.path == "/v1/stats":
            seen_stats_query.append(req.url.query.decode("ascii"))
            return httpx.Response(
                200,
                json={
                    "since": "2026-01-01T00:00:00Z",
                    "until": "2026-01-02T00:00:00Z",
                    "group_by": [],
                    "operations": [],
                    "cost": [],
                    "cold_warm": [],
                    "strategies": [],
                },
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        prov = client.providers.list(window=600)
        assert prov.window_s == 600
        assert prov.providers[0].name == "docker"
        assert prov.telemetry is not None and prov.telemetry.written == 10

        stats = client.stats.get(
            since=datetime(2026, 1, 1, tzinfo=timezone.utc),
            group_by=[],
        )
        assert stats.group_by == []
        assert "group_by=" in seen_stats_query[0]


def test_validation_and_timeout_errors() -> None:
    def handler(_req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(DruidoTimeoutError) as err:
            client.sandboxes.list()
        assert err.value.code == "request_timeout"

        with pytest.raises(InvalidArgumentError):
            client.sandboxes.set_timeout("sbx_1", 0)
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.set_timeout("sbx_1", True)
        with pytest.raises(InvalidArgumentError):
            client.providers.list(window=0)
        bad_network: Any = {"egress": "allow", "unknown": "x"}
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(network=bad_network)


def test_conflict_and_is_running() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload())
        if req.method == "GET" and req.url.path == "/v1/sandboxes/sbx_abc123":
            return httpx.Response(200, json=_sandbox_payload(state="stopped"))
        if req.url.path == "/v1/sandboxes/sbx_abc123/exec":
            return httpx.Response(
                409,
                json={"error": {"code": "conflict", "message": "stopped", "class": "user_error"}},
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = client.sandboxes.create()
        assert sb.is_running() is False
        with pytest.raises(ConflictError):
            sb.exec("echo hi")
