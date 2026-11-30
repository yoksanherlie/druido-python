"""Quickstart example using the synchronous Druido client.

Run with:
  export DRUIDO_API_KEY=drd_...
  export DRUIDO_BASE_URL=http://127.0.0.1:8080
  python examples/quickstart.py
"""

from __future__ import annotations

from druido import Druido, RoutingOptions


def main() -> None:
    with Druido(default_routing=RoutingOptions(strategy="priority")) as client:
        with client.sandboxes.create(timeout=120, workload_type="quickstart") as sb:
            print(f"Created sandbox {sb.id} on provider {sb.provider}")

            sb.files.write("/tmp/hello.py", "print('hello from druido')\n")
            res = sb.exec(
                "python3 /tmp/hello.py",
                timeout=30,
                on_stdout=lambda chunk: print(chunk, end="", flush=True),
                check=True,
            )
            print(f"Exit {res.exit_code} in {res.duration_ms:.1f}ms")

        stats = client.stats.get(group_by=["provider", "workload_type"])
        print(f"Tracked {len(stats.operations)} operation group(s)")


if __name__ == "__main__":
    main()
