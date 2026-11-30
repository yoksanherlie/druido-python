from __future__ import annotations

from datetime import datetime, timezone

import pytest

from druido import (
    AsyncDruido,
    AuthenticationError,
    CommandExitError,
    CommandTimeoutError,
    Druido,
    InvalidArgumentError,
    NetworkOptions,
    RoutingOptions,
    SandboxFileNotFoundError,
    SandboxNotFoundError,
)

from .conftest import ServerTarget


def test_sync_end_to_end(druido_server: ServerTarget) -> None:
    provider = druido_server.provider
    with Druido(api_key=druido_server.api_key, base_url=druido_server.base_url) as client:
        assert client.health().status == "ok"

        with client.sandboxes.create(
            timeout=120,
            env={"GREETING": "hello"},
            metadata={"suite": "python-sdk-integration"},
            workload_type="sdk-test",
            routing=RoutingOptions(strategy="priority", providers=[provider]),
        ) as sb:
            assert sb.id.startswith("sbx_")
            assert sb.provider == provider
            assert sb.routing is not None
            assert sb.routing.strategy == "priority"
            assert sb.routing.attempts[-1].success is True

            # Non-streaming exec with env, cwd, and label
            r = sb.exec(
                'echo "$GREETING $WHO"; pwd',
                env={"WHO": "world"},
                cwd="/tmp",
                label="greet",
            )
            assert r.exit_code == 0
            assert r.stdout == "hello world\n/tmp\n"
            assert r.stderr == ""

            # Non-zero exit returns result by default; check=True raises CommandExitError
            r_fail = sb.exec("echo partial; echo bad >&2; exit 3")
            assert r_fail.exit_code == 3
            assert r_fail.stdout == "partial\n"
            assert r_fail.stderr == "bad\n"
            with pytest.raises(CommandExitError) as exit_err:
                sb.exec("echo partial; exit 7", check=True)
            assert exit_err.value.exit_code == 7
            assert exit_err.value.stdout == "partial\n"

            # Streaming exec (SSE) with UTF-8
            out_chunks: list[str] = []
            err_chunks: list[str] = []
            r_stream = sb.exec(
                'echo one; echo two >&2; printf "héllo 👋"',
                on_stdout=out_chunks.append,
                on_stderr=err_chunks.append,
            )
            assert "".join(out_chunks) == "one\nhéllo 👋"
            assert "".join(err_chunks) == "two\n"
            assert r_stream.stdout == "one\nhéllo 👋"
            assert r_stream.stderr == "two\n"

            # Command timeout in both JSON and SSE modes
            with pytest.raises(CommandTimeoutError):
                sb.exec("sleep 5", timeout=0.2)
            with pytest.raises(CommandTimeoutError):
                sb.exec("sleep 5", timeout=0.2, on_stdout=lambda _: None)

            # Files: text, binary, stream, and missing file error
            sb.files.write("/tmp/dir/notes.txt", "grüße\nline 2\n", label="write-notes")
            assert sb.files.read_text("/tmp/dir/notes.txt", label="read-notes") == "grüße\nline 2\n"
            assert sb.exec("cat /tmp/dir/notes.txt").stdout == "grüße\nline 2\n"

            payload = bytes(i % 256 for i in range(1024))
            sb.files.write("/tmp/all-bytes.bin", payload)
            assert sb.files.read_bytes("/tmp/all-bytes.bin") == payload
            with sb.files.stream("/tmp/all-bytes.bin") as stream:
                assert b"".join(stream) == payload

            with pytest.raises(SandboxFileNotFoundError) as nf:
                sb.files.read_text("/does/not/exist")
            assert nf.value.code == "not_found"
            assert nf.value.status_code == 404
            assert nf.value.request_id is not None

            # Timeout update & get_info
            updated = sb.set_timeout(600)
            assert updated.timeout_s == 600
            left_s = (updated.expires_at - datetime.now(timezone.utc)).total_seconds()
            assert 585 < left_s <= 602
            assert sb.is_running() is True

            # Connect from another handle
            attached = client.sandboxes.connect(sb.id)
            assert attached.id == sb.id
            assert attached.routing is None
            assert attached.files.read_text("/tmp/dir/notes.txt") == "grüße\nline 2\n"

            # List sandboxes
            listed = client.sandboxes.list(state="running", provider=provider)
            assert any(item.id == sb.id for item in listed)

            # Providers & stats endpoints
            providers_res = client.providers.list(window=3600)
            assert any(p.name == provider for p in providers_res.providers)

            stats = client.stats.get(group_by=["provider", "workload_type", "label"])
            assert stats.group_by == ["provider", "workload_type", "label"]

            sandbox_id = sb.id

        # Exited `with` block -> sandbox was deleted
        info_after = client.sandboxes.get(sandbox_id)
        assert info_after.state == "ended"
        assert info_after.end_reason == "deleted"
        with pytest.raises(SandboxNotFoundError):
            client.sandboxes.connect(sandbox_id)

        # Auth error check
        with Druido(api_key="drd_wrong", base_url=druido_server.base_url) as bad_client:
            with pytest.raises(AuthenticationError) as auth_err:
                bad_client.sandboxes.list()
            assert auth_err.value.code == "unauthorized"
            assert auth_err.value.status_code == 401


def test_sync_network_egress_none(druido_server: ServerTarget) -> None:
    provider = druido_server.provider
    with Druido(api_key=druido_server.api_key, base_url=druido_server.base_url) as client:
        if provider == "fake":
            with pytest.raises(InvalidArgumentError) as err:
                client.sandboxes.create(
                    timeout=60,
                    network=NetworkOptions(egress="none"),
                    routing=RoutingOptions(providers=[provider]),
                )
            assert err.value.code == "unsupported"
            return

        with client.sandboxes.create(
            timeout=60,
            network=NetworkOptions(egress="none"),
            routing=RoutingOptions(providers=[provider]),
        ) as sb:
            assert sb.get_info().network.egress == "none"
            sb.files.write("/tmp/offline.txt", "ok")
            assert sb.files.read_text("/tmp/offline.txt") == "ok"


async def test_async_end_to_end(druido_server: ServerTarget) -> None:
    provider = druido_server.provider
    async with AsyncDruido(
        api_key=druido_server.api_key,
        base_url=druido_server.base_url,
    ) as client:
        assert (await client.health()).status == "ok"
        async with await client.sandboxes.create(
            timeout=120,
            routing=RoutingOptions(strategy="priority", providers=[provider]),
        ) as sb:
            await sb.files.write("/tmp/async.txt", "hello async")
            assert await sb.files.read_text("/tmp/async.txt") == "hello async"

            chunks: list[str] = []

            async def on_out(data: str) -> None:
                chunks.append(data)

            res = await sb.exec("cat /tmp/async.txt", on_stdout=on_out)
            assert res.exit_code == 0
            assert "".join(chunks) == "hello async"

            prov = await client.providers.list()
            assert any(p.name == provider for p in prov.providers)
            stats = await client.stats.get(group_by=[])
            assert stats.group_by == []
            sandbox_id = sb.id

        ended = await client.sandboxes.get(sandbox_id)
        assert ended.state == "ended"
