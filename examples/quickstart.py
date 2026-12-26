"""Quickstart example using the synchronous Druido client.

Run with:
  export DRUIDO_API_KEY=drd_...
  export DRUIDO_BASE_URL=http://127.0.0.1:8080
  python examples/quickstart.py
"""

from __future__ import annotations

from druido import Druido, MountRequest, PortabilityPolicy, RoutingOptions


def main() -> None:
    with Druido(default_routing=RoutingOptions(strategy="priority")) as client:
        vol = client.volumes.create(name="quickstart-vol")
        try:
            with client.sandboxes.create(
                timeout=120,
                workload_type="quickstart",
                mounts=[MountRequest(volume_id=vol.id, path="/workspace")],
                portability=PortabilityPolicy(auto_failover=True, sync_after_exec=True),
            ) as sb:
                print(f"Created sandbox {sb.id} on provider {sb.provider}")

                sb.files.write("/workspace/hello.py", "print('hello from druido')\n")
                res = sb.exec(
                    "python3 /workspace/hello.py",
                    timeout=30,
                    idempotent=True,
                    on_stdout=lambda chunk: print(chunk, end="", flush=True),
                    on_migrated=lambda ev: print(
                        f"[migrated {ev.previous_provider} -> {ev.provider} gen={ev.compute_generation}]"
                    ),
                    check=True,
                )
                print(f"Exit {res.exit_code} in {res.duration_ms:.1f}ms")
        finally:
            client.volumes.delete(vol.id, force=True, missing_ok=True)

        stats = client.stats.get(group_by=["provider", "workload_type"])
        print(f"Tracked {len(stats.operations)} operation group(s)")


if __name__ == "__main__":
    main()
