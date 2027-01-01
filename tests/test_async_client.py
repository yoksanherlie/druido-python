from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from druido import (
    AsyncDruido,
    CommandExitError,
    DruidoError,
    NetworkOptions,
    SandboxNotFoundError,
)


def _create_payload(**overrides: Any) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "id": "sbx_async1",
        "provider": "docker",
        "state": "running",
        "template": "base",
        "cpu": 1,
        "memory_mb": 512,
        "timeout_s": 300,
        "workload_type": "default",
        "metadata": {},
        "strategy": "priority",
        "created_at": now.isoformat().replace("+00:00", "Z"),
        "updated_at": now.isoformat().replace("+00:00", "Z"),
        "expires_at": (now + timedelta(seconds=300)).isoformat().replace("+00:00", "Z"),
        "network": {"egress": "allow"},
        "cold": False,
        "routing": {
            "decision_id": "dec_a1",
            "strategy": "priority",
            "explored": False,
            "candidates": [{"provider": "docker", "score": -1.0}],
            "attempts": [{"provider": "docker", "success": True, "latency_ms": 10.0}],
            "router_overhead_ms": 0.5,
        },
    }
    payload.update(overrides)
    return payload


async def test_async_full_lifecycle_streaming_and_files() -> None:
    stored: dict[str, bytes] = {}
    deleted: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload())
        if req.method == "PUT" and req.url.path == "/v1/sandboxes/sbx_async1/files":
            stored[req.url.params["path"]] = req.read()
            return httpx.Response(204)
        if req.method == "GET" and req.url.path == "/v1/sandboxes/sbx_async1/files":
            return httpx.Response(
                200,
                content=stored[req.url.params["path"]],
                headers={"Content-Type": "application/octet-stream"},
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_async1/exec":
            if req.headers.get("accept") == "text/event-stream":
                sse = (
                    b'event: stdout\ndata: {"data":"async "}\n\n'
                    b'event: stdout\ndata: {"data":"ok\\n"}\n\n'
                    b'event: exit\ndata: {"exit_code":2,"duration_ms":5.0}\n\n'
                )
                return httpx.Response(
                    200,
                    content=sse,
                    headers={"Content-Type": "text/event-stream", "X-Request-Id": "req_async_sse"},
                )
            return httpx.Response(
                200,
                json={"stdout": "", "stderr": "boom\n", "exit_code": 4, "duration_ms": 3.0},
                headers={"X-Request-Id": "req_async_json"},
            )
        if req.method == "DELETE" and req.url.path == "/v1/sandboxes/sbx_async1":
            deleted.append(req.url.path)
            return httpx.Response(204)
        if req.method == "GET" and req.url.path == "/healthz":
            return httpx.Response(200, json={"status": "ok"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async def gen_chunks() -> AsyncIterator[bytes]:
        yield b"chunk1-"
        yield b"chunk2"

    async with AsyncDruido(
        api_key="drd_test",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert (await client.health()).status == "ok"

        async with await client.sandboxes.create() as sb:
            await sb.files.write("/tmp/async.bin", gen_chunks())
            assert await sb.files.read_bytes("/tmp/async.bin") == b"chunk1-chunk2"
            async with sb.files.stream("/tmp/async.bin") as chunks:
                got = b"".join([c async for c in chunks])
            assert got == b"chunk1-chunk2"

            seen: list[str] = []

            async def async_cb(chunk: str) -> None:
                seen.append(chunk)

            # Default check=False returns result even when exit_code == 2.
            res = await sb.exec("cmd", on_stdout=async_cb)
            assert seen == ["async ", "ok\n"]
            assert res.exit_code == 2
            assert res.stdout == "async ok\n"

            with pytest.raises(CommandExitError) as exc_info:
                await sb.exec("cmd", on_stdout=seen.append, check=True)
            assert exc_info.value.exit_code == 2
            assert exc_info.value.request_id == "req_async_sse"

            with pytest.raises(CommandExitError) as json_exc:
                await sb.exec("cmd", check=True)
            assert json_exc.value.exit_code == 4
            assert json_exc.value.request_id == "req_async_json"

    assert deleted == ["/v1/sandboxes/sbx_async1"]


async def test_async_fail_closed_egress_none() -> None:
    deleted: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            return httpx.Response(201, json=_create_payload(network={"egress": "allow"}))
        if req.method == "DELETE":
            deleted.append(req.url.path)
            return httpx.Response(204)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async with AsyncDruido(
        api_key="drd_test",
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(DruidoError) as exc_info:
            await client.sandboxes.create(network=NetworkOptions(egress="none"))
        assert exc_info.value.code == "unsupported"

    assert deleted == ["/v1/sandboxes/sbx_async1"]


async def test_async_delete_missing_ok() -> None:
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            404,
            json={
                "error": {
                    "code": "sandbox_not_found",
                    "message": "not found",
                    "class": "user_error",
                }
            },
        )

    async with AsyncDruido(
        api_key="drd_test",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert await client.sandboxes.delete("sbx_missing", missing_ok=True) is False
        with pytest.raises(SandboxNotFoundError):
            await client.sandboxes.delete("sbx_missing")
