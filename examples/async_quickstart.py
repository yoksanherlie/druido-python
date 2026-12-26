"""Quickstart example using the asynchronous AsyncDruido client.

Run with:
  export DRUIDO_API_KEY=drd_...
  export DRUIDO_BASE_URL=http://127.0.0.1:8080
  python examples/async_quickstart.py
"""

from __future__ import annotations

import asyncio

from druido import AsyncDruido, MountRequest, PortabilityPolicy, RoutingOptions


async def main() -> None:
    async with AsyncDruido(default_routing=RoutingOptions(strategy="fastest")) as client:
        vol = await client.volumes.create(name="async-quickstart-vol")
        try:
            async with await client.sandboxes.create(
                timeout=120,
                mounts=[MountRequest(volume_id=vol.id, path="/workspace")],
                portability=PortabilityPolicy(auto_failover=True, sync_after_exec=True),
            ) as sb:
                print(f"Created sandbox {sb.id} on provider {sb.provider}")
                await sb.files.write("/workspace/app.py", "print(6 * 7)\n")
                res = await sb.exec(
                    "python3 /workspace/app.py",
                    idempotent=True,
                    on_stdout=lambda chunk: print(chunk, end="", flush=True),
                    on_retry=lambda ev: print(
                        f"[retry {ev.reason} {ev.previous_provider} -> {ev.provider}]"
                    ),
                    check=True,
                )
                print(f"Exit {res.exit_code} in {res.duration_ms:.1f}ms")
        finally:
            await client.volumes.delete(vol.id, force=True, missing_ok=True)


if __name__ == "__main__":
    asyncio.run(main())
