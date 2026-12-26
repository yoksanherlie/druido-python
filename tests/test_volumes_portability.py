from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from druido import (
    AsyncDruido,
    CommandExitError,
    ComputeLostRecoveredError,
    Druido,
    DruidoError,
    ExecMigratedEvent,
    ExecRetryEvent,
    InvalidArgumentError,
    MountRequest,
    NetworkOptions,
    PortabilityPolicy,
    RecoveryDetails,
    StreamError,
    VolumeNotFoundError,
)


def _now_iso(offset_s: int = 0) -> str:
    return (
        (datetime.now(timezone.utc) + timedelta(seconds=offset_s))
        .isoformat()
        .replace("+00:00", "Z")
    )


def _volume_payload(**overrides: Any) -> dict[str, Any]:
    now = _now_iso()
    base: dict[str, Any] = {
        "id": "vol_abc123",
        "name": "workspace",
        "backend": "archil",
        "region": "us-east-1",
        "credential_source": "managed",
        "state": "ready",
        "lease_epoch": 2,
        "active_sandbox_id": "sbx_abc123",
        "dirty": False,
        "last_synced_at": now,
        "last_checkpoint": "ckpt-1",
        "metadata": {"team": "infra"},
        "created_at": now,
        "updated_at": now,
    }
    base.update(overrides)
    return base


def _sandbox_payload(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "id": "sbx_abc123",
        "provider": "e2b",
        "region": "us-east-1",
        "state": "running",
        "template": "python",
        "cpu": 2,
        "memory_mb": 1024,
        "timeout_s": 300,
        "workload_type": "default",
        "metadata": {},
        "strategy": "priority",
        "created_at": _now_iso(),
        "updated_at": _now_iso(),
        "expires_at": _now_iso(300),
        "network": {"egress": "allow"},
        "mounts": [
            {
                "volume_id": "vol_abc123",
                "path": "/workspace",
                "mode": "rw_exclusive",
                "lease_epoch": 2,
            }
        ],
        "compute_generation": 1,
        "failover_count": 0,
        "portability": {
            "auto_failover": True,
            "sync_after_exec": True,
            "checkpoint_before_exec": True,
            "max_failovers": 3,
        },
    }
    base.update(overrides)
    return base


def _routing_summary(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "decision_id": "dec_1",
        "strategy": "priority",
        "explored": False,
        "candidates": [{"provider": "daytona", "score": 1.0}],
        "attempts": [{"provider": "daytona", "success": True, "latency_ms": 20.0}],
        "router_overhead_ms": 1.5,
    }
    base.update(overrides)
    return base


def test_sync_volumes_lifecycle_checkpoints_and_files() -> None:
    calls: list[tuple[str, str, dict[str, str], str, bytes]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(
            (
                req.method,
                req.url.path,
                dict(req.url.params),
                req.headers.get("accept", ""),
                req.read(),
            )
        )
        if req.method == "POST" and req.url.path == "/v1/volumes":
            return httpx.Response(201, json=_volume_payload())
        if req.method == "GET" and req.url.path == "/v1/volumes":
            return httpx.Response(200, json={"volumes": [_volume_payload()]})
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123":
            return httpx.Response(200, json=_volume_payload())
        if req.method == "POST" and req.url.path == "/v1/volumes/vol_abc123/sync":
            return httpx.Response(200, json=_volume_payload(dirty=False))
        if req.method == "POST" and req.url.path == "/v1/volumes/vol_abc123/checkpoints":
            return httpx.Response(
                201,
                json={
                    "id": "ckpt_1",
                    "volume_id": "vol_abc123",
                    "name": "snap-1",
                    "created_at": _now_iso(),
                },
            )
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123/checkpoints":
            return httpx.Response(
                200,
                json={
                    "checkpoints": [
                        {
                            "id": "ckpt_1",
                            "volume_id": "vol_abc123",
                            "name": "snap-1",
                            "created_at": _now_iso(),
                        }
                    ]
                },
            )
        if req.method == "PUT" and req.url.path == "/v1/volumes/vol_abc123/files":
            return httpx.Response(204)
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123/files":
            if "path" in req.url.params:
                return httpx.Response(
                    200,
                    content=b"hello",
                    headers={"Content-Type": "application/octet-stream"},
                )
            return httpx.Response(
                200,
                json={
                    "entries": [
                        {
                            "path": "app/main.py",
                            "is_dir": False,
                            "size": 5,
                            "mod_time": _now_iso(),
                        }
                    ]
                },
            )
        if req.method == "DELETE" and req.url.path == "/v1/volumes/vol_abc123":
            return httpx.Response(204)
        if req.method == "DELETE" and req.url.path == "/v1/volumes/vol_missing":
            return httpx.Response(
                404,
                json={"error": {"code": "volume_not_found", "message": "not found"}},
            )
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        vol = client.volumes.create(
            name="workspace",
            backend="archil",
            region="us-east-1",
            metadata={"team": "infra"},
            from_volume_id="vol_src",
            from_checkpoint="base",
        )
        assert vol.id == "vol_abc123"
        assert vol.credential_source == "managed"
        assert vol.last_synced_at is not None

        vols = client.volumes.list(backend="archil", state="ready", limit=10)
        assert len(vols) == 1
        assert client.volumes.get(vol.id).lease_epoch == 2
        assert client.volumes.sync(vol.id).dirty is False

        ckpt = client.volumes.create_checkpoint(vol.id, "snap-1")
        assert ckpt.name == "snap-1"
        assert len(client.volumes.list_checkpoints(vol.id)) == 1

        client.volumes.write_file(vol.id, "app/main.py", "hello")
        assert client.volumes.read_file(vol.id, "app/main.py") == b"hello"
        entries = client.volumes.list_files(vol.id, dir="app")
        assert entries[0].path == "app/main.py"
        assert entries[0].size == 5
        assert client.volumes.list_files(vol.id)

        assert client.volumes.delete(vol.id, force=True) is True
        assert client.volumes.delete("vol_missing", missing_ok=True) is False
        with pytest.raises(VolumeNotFoundError):
            client.volumes.delete("vol_missing")

    create_body = json.loads(calls[0][4])
    assert create_body == {
        "name": "workspace",
        "backend": "archil",
        "region": "us-east-1",
        "metadata": {"team": "infra"},
        "from_volume_id": "vol_src",
        "from_checkpoint": "base",
    }
    assert calls[1][2] == {"backend": "archil", "state": "ready", "limit": "10"}

    # Verify list_files omits `path` (server treats any ?path= as download) and sets Accept headers.
    read_call = next(
        c for c in calls if c[0] == "GET" and c[1].endswith("/files") and "path" in c[2]
    )
    assert read_call[2] == {"path": "app/main.py"}
    assert read_call[3] == "application/octet-stream"

    list_dir_call = next(
        c for c in calls if c[0] == "GET" and c[1].endswith("/files") and "dir" in c[2]
    )
    assert "path" not in list_dir_call[2]
    assert list_dir_call[2] == {"dir": "app"}
    assert list_dir_call[3] == "application/json"

    list_root_call = next(
        c for c in calls if c[0] == "GET" and c[1].endswith("/files") and not c[2]
    )
    assert "path" not in list_root_call[2]

    del_force_call = next(c for c in calls if c[0] == "DELETE" and c[1].endswith("vol_abc123"))
    assert del_force_call[2] == {"force": "true"}


async def test_async_volumes_lifecycle_and_files() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/volumes":
            return httpx.Response(201, json=_volume_payload())
        if req.method == "GET" and req.url.path == "/v1/volumes":
            return httpx.Response(200, json={"volumes": [_volume_payload()]})
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123":
            return httpx.Response(200, json=_volume_payload())
        if req.method == "POST" and req.url.path == "/v1/volumes/vol_abc123/sync":
            return httpx.Response(200, json=_volume_payload())
        if req.method == "POST" and req.url.path == "/v1/volumes/vol_abc123/checkpoints":
            return httpx.Response(
                201,
                json={
                    "id": "ckpt_a",
                    "volume_id": "vol_abc123",
                    "name": "s1",
                    "created_at": _now_iso(),
                },
            )
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123/checkpoints":
            return httpx.Response(
                200,
                json={
                    "checkpoints": [
                        {
                            "id": "ckpt_a",
                            "volume_id": "vol_abc123",
                            "name": "s1",
                            "created_at": _now_iso(),
                        }
                    ]
                },
            )
        if req.method == "PUT" and req.url.path == "/v1/volumes/vol_abc123/files":
            return httpx.Response(204)
        if req.method == "GET" and req.url.path == "/v1/volumes/vol_abc123/files":
            if "path" in req.url.params:
                return httpx.Response(200, content=b"async-data")
            return httpx.Response(
                200,
                json={"entries": [{"path": "a.txt", "is_dir": False, "size": 10}]},
            )
        if req.method == "DELETE" and req.url.path == "/v1/volumes/vol_abc123":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    async with AsyncDruido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        vol = await client.volumes.create(name="workspace")
        assert len(await client.volumes.list()) == 1
        assert (await client.volumes.get(vol.id)).id == vol.id
        assert (await client.volumes.sync(vol.id)).id == vol.id
        assert (await client.volumes.create_checkpoint(vol.id, "s1")).name == "s1"
        assert len(await client.volumes.list_checkpoints(vol.id)) == 1
        await client.volumes.write_file(vol.id, "a.txt", b"async-data")
        assert await client.volumes.read_file(vol.id, "a.txt") == b"async-data"
        assert (await client.volumes.list_files(vol.id))[0].path == "a.txt"
        assert await client.volumes.delete(vol.id, force=True) is True


def test_volume_and_portability_validation() -> None:
    with Druido(
        api_key="drd_test",
        transport=httpx.MockTransport(lambda req: httpx.Response(500)),
    ) as client:
        with pytest.raises(InvalidArgumentError):
            client.volumes.create(from_checkpoint="snap-1")
        with pytest.raises(InvalidArgumentError):
            client.volumes.create(name="x" * 65)
        with pytest.raises(InvalidArgumentError):
            client.volumes.create_checkpoint("vol_1", "")
        with pytest.raises(InvalidArgumentError):
            client.volumes.create_checkpoint("vol_1", "   ")
        with pytest.raises(InvalidArgumentError):
            client.volumes.list(limit=True)
        with pytest.raises(InvalidArgumentError):
            client.volumes.list(state="bogus")  # type: ignore[arg-type]
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(
                mounts=[{"volume_id": "vol_1", "extra": 1}]  # type: ignore[list-item]
            )
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(
                mounts=[MountRequest(volume_id="vol_1", mode="invalid")]  # type: ignore[arg-type]
            )
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(portability={"max_failovers": True})
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(
                portability={"unknown_flag": True}  # type: ignore[arg-type]
            )
        with pytest.raises(InvalidArgumentError):
            client.sandboxes.create(portability=PortabilityPolicy(max_failovers=101))


def test_volume_retry_safety_get_only() -> None:
    attempts = 0

    def flaky(req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("transient")
        if req.method == "GET":
            return httpx.Response(200, json=_volume_payload())
        return httpx.Response(200, json=_volume_payload())

    with Druido(
        api_key="drd_test",
        retries=2,
        transport=httpx.MockTransport(flaky),
    ) as client:
        assert client.volumes.get("vol_abc123").id == "vol_abc123"
        assert attempts == 2

        attempts = 0
        with pytest.raises(DruidoError):
            client.volumes.sync("vol_abc123")
        assert attempts == 1

        attempts = 0
        with pytest.raises(DruidoError):
            client.volumes.write_file("vol_abc123", "x.txt", b"data")
        assert attempts == 1

        attempts = 0
        with pytest.raises(DruidoError):
            client.volumes.delete("vol_abc123")
        assert attempts == 1


def test_create_with_mounts_portability_migrate_recover_and_fail_closed_egress() -> None:
    seen_bodies: dict[str, Any] = {}
    deleted: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes":
            body = json.loads(req.content)
            seen_bodies["create"] = body
            if body.get("network", {}).get("egress") == "none":
                return httpx.Response(
                    201,
                    json={
                        **_sandbox_payload(id="sbx_leak", network={"egress": "allow"}),
                        "cold": False,
                        "routing": _routing_summary(),
                    },
                )
            return httpx.Response(
                201,
                json={
                    **_sandbox_payload(),
                    "cold": True,
                    "routing": _routing_summary(),
                },
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/migrate":
            seen_bodies["migrate"] = json.loads(req.content)
            return httpx.Response(
                200,
                json={
                    "sandbox": _sandbox_payload(
                        provider="daytona",
                        region="us-west-2",
                        compute_generation=2,
                    ),
                    "routing": _routing_summary(),
                    "previous_provider": "e2b",
                    "compute_generation": 2,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/recover":
            seen_bodies["recover"] = json.loads(req.content)
            return httpx.Response(
                200,
                json={
                    "sandbox": _sandbox_payload(
                        provider="modal",
                        region="us-central-1",
                        compute_generation=3,
                    ),
                    "routing": _routing_summary(),
                    "volume_dirty": True,
                },
            )
        if req.method == "DELETE":
            deleted.append(req.url.path)
            return httpx.Response(204)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        with client.sandboxes.create(
            mounts=[{"volume_id": "vol_abc123", "path": "/workspace", "mode": "rw_exclusive"}],
            portability=PortabilityPolicy(
                auto_failover=True,
                sync_after_exec=True,
                checkpoint_before_exec=True,
                max_failovers=5,
            ),
        ) as sb:
            assert sb.compute_generation == 1
            assert seen_bodies["create"]["mounts"] == [
                {"volume_id": "vol_abc123", "path": "/workspace", "mode": "rw_exclusive"}
            ]
            assert seen_bodies["create"]["portability"] == {
                "auto_failover": True,
                "sync_after_exec": True,
                "checkpoint_before_exec": True,
                "max_failovers": 5,
            }

            migrated = sb.migrate(
                providers=["daytona"],
                region="us-west-2",
                strategy="cheapest",
                exclude_current=True,
                force=True,
            )
            assert migrated.previous_provider == "e2b"
            assert migrated.compute_generation == 2
            assert sb.provider == "daytona"
            assert sb.region == "us-west-2"
            assert sb.compute_generation == 2
            assert seen_bodies["migrate"] == {
                "providers": ["daytona"],
                "region": "us-west-2",
                "strategy": "cheapest",
                "exclude_current": True,
                "force": True,
            }

            with pytest.raises(InvalidArgumentError):
                sb.recover(timeout=True)

            recovered = sb.recover(
                timeout=120.5,
                restore_checkpoint="snap-1",
                strategy="reliable",
            )
            assert recovered.volume_dirty is True
            assert sb.provider == "modal"
            assert sb.region == "us-central-1"
            assert sb.compute_generation == 3
            assert seen_bodies["recover"] == {
                "strategy": "reliable",
                "timeout_s": 121,
                "restore_checkpoint": "snap-1",
            }

        with pytest.raises(DruidoError) as exc_info:
            client.sandboxes.create(
                mounts=[MountRequest(volume_id="vol_abc123")],
                network=NetworkOptions(egress="none"),
            )
        assert exc_info.value.code == "unsupported"
        assert "/v1/sandboxes/sbx_leak" in deleted


def test_sync_exec_idempotent_sse_migrated_retry_and_recovery_error() -> None:
    seen_bodies: list[dict[str, Any]] = []
    mode = "replay"

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/exec":
            seen_bodies.append(json.loads(req.content))
            if mode == "replay":
                sse = (
                    b'event: migrated\ndata: {"previous_provider":"e2b","provider":"daytona","compute_generation":2}\n\n'
                    b'event: stdout\ndata: {"data":"partial"}\n\n'
                    b'event: retry\ndata: {"reason":"compute_lost","previous_provider":"daytona","provider":"modal","compute_generation":3,"checkpoint_restored":true}\n\n'
                    b'event: stdout\ndata: {"data":"final"}\n\n'
                    b'event: exit\ndata: {"exit_code":7,"duration_ms":12.5,"provider":"modal","compute_generation":3,"recovered":true}\n\n'
                )
                return httpx.Response(
                    200, content=sse, headers={"Content-Type": "text/event-stream"}
                )
            if mode == "bad_migrated":
                sse = b'event: migrated\ndata: {"previous_provider":"e2b","provider":"daytona","compute_generation":true}\n\n'
                return httpx.Response(
                    200, content=sse, headers={"Content-Type": "text/event-stream"}
                )
            if mode == "recovery_error":
                sse = (
                    b"event: error\n"
                    b'data: {"error":{"code":"compute_lost_recovered","message":"lost mid-exec","class":"provider_error",'
                    b'"recovery":{"recovered":true,"provider":"modal","compute_generation":4,"volume_dirty":true,"partial_stdout":"abc"}}}\n\n'
                )
                return httpx.Response(
                    200, content=sse, headers={"Content-Type": "text/event-stream"}
                )
            sse = b'event: migrated\ndata: {"previous_provider":"e2b","provider":"daytona","compute_generation":2}\n\n'
            return httpx.Response(200, content=sse, headers={"Content-Type": "text/event-stream"})
        if req.method == "GET" and req.url.path == "/v1/sandboxes/sbx_abc123":
            return httpx.Response(200, json=_sandbox_payload())
        raise AssertionError(f"unexpected {req.method} {req.url}")

    with Druido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = client.sandboxes.connect("sbx_abc123")
        assert sb.compute_generation == 1
        migrated_evs: list[ExecMigratedEvent] = []
        retry_evs: list[ExecRetryEvent] = []
        chunks: list[str] = []

        res = sb.exec(
            "run-job",
            idempotent=True,
            on_stdout=chunks.append,
            on_migrated=migrated_evs.append,
            on_retry=retry_evs.append,
        )
        assert seen_bodies[0]["idempotent"] is True
        assert migrated_evs == [
            ExecMigratedEvent(previous_provider="e2b", provider="daytona", compute_generation=2)
        ]
        assert retry_evs == [
            ExecRetryEvent(
                reason="compute_lost",
                previous_provider="daytona",
                provider="modal",
                compute_generation=3,
                checkpoint_restored=True,
            )
        ]
        assert chunks == ["partial", "final"]
        # ExecResult reflects the clean replayed output after retry cleared dead-attempt output.
        assert res.stdout == "final"
        assert res.exit_code == 7
        assert res.provider == "modal"
        assert res.compute_generation == 3
        assert res.recovered is True
        assert sb.provider == "modal"
        assert sb.compute_generation == 3

        with pytest.raises(CommandExitError) as exit_exc:
            sb.exec("run-job", on_migrated=lambda _ev: None, check=True)
        assert exit_exc.value.provider == "modal"
        assert exit_exc.value.compute_generation == 3
        assert exit_exc.value.recovered is True

        mode = "bad_migrated"
        with pytest.raises(StreamError):
            sb.exec("run-job", on_migrated=lambda _ev: None)

        mode = "recovery_error"
        with pytest.raises(ComputeLostRecoveredError) as rec_exc:
            sb.exec("run-job", on_migrated=lambda _ev: None)
        assert rec_exc.value.recovery == RecoveryDetails(
            recovered=True,
            provider="modal",
            compute_generation=4,
            volume_dirty=True,
            partial_stdout="abc",
            partial_stderr=None,
        )

        mode = "cb_boom"

        class CustomBoom(RuntimeError):
            pass

        def boom(_ev: ExecMigratedEvent) -> None:
            raise CustomBoom("user callback boom")

        with pytest.raises(CustomBoom, match="user callback boom"):
            sb.exec("run-job", on_migrated=boom)


async def test_async_migrate_recover_and_unwrapped_retry_callback_error() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/sandboxes/sbx_abc123":
            return httpx.Response(200, json=_sandbox_payload())
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/migrate":
            return httpx.Response(
                200,
                json={
                    "sandbox": _sandbox_payload(provider="daytona", compute_generation=2),
                    "routing": _routing_summary(),
                    "previous_provider": "e2b",
                    "compute_generation": 2,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/recover":
            return httpx.Response(
                200,
                json={
                    "sandbox": _sandbox_payload(provider="vercel", compute_generation=3),
                    "routing": _routing_summary(),
                    "volume_dirty": False,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/sandboxes/sbx_abc123/exec":
            sse = b'event: retry\ndata: {"reason":"crash","previous_provider":"daytona","provider":"vercel","compute_generation":3,"checkpoint_restored":true}\n\n'
            return httpx.Response(200, content=sse, headers={"Content-Type": "text/event-stream"})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    class AsyncBoom(RuntimeError):
        pass

    async def on_retry_boom(_ev: ExecRetryEvent) -> None:
        raise AsyncBoom("async retry boom")

    async with AsyncDruido(api_key="drd_test", transport=httpx.MockTransport(handler)) as client:
        sb = await client.sandboxes.connect("sbx_abc123")
        assert sb.compute_generation == 1
        mig = await sb.migrate()
        assert mig.previous_provider == "e2b"
        assert sb.provider == "daytona"
        assert sb.compute_generation == 2

        rec = await sb.recover(timeout=60)
        assert rec.volume_dirty is False
        assert sb.provider == "vercel"
        assert sb.compute_generation == 3

        with pytest.raises(AsyncBoom, match="async retry boom"):
            await sb.exec("cmd", idempotent=True, on_retry=on_retry_boom)
