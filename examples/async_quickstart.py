"""Quickstart example using the asynchronous AsyncDruido client.

Run with:
  export DRUIDO_API_KEY=drd_...
  export DRUIDO_BASE_URL=http://127.0.0.1:8080
  python examples/async_quickstart.py
"""

from __future__ import annotations

import asyncio

from druido import AsyncDruido, RoutingOptions


async def main() -> None:
    async with AsyncDruido(default_routing=RoutingOptions(strategy="fastest")) as client:
        async with await client.sandboxes.create(timeout=120) as sb:
            print(f"Created sandbox {sb.id} on provider {sb.provider}")
            await sb.files.write("/tmp/app.py", "print(6 * 7)\n")
            res = await sb.exec(
                "python3 /tmp/app.py",
                on_stdout=lambda chunk: print(chunk, end="", flush=True),
                check=True,
            )
            print(f"Exit {res.exit_code} in {res.duration_ms:.1f}ms")


if __name__ == "__main__":
    asyncio.run(main())
