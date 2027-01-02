<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/brand/druido-wordmark-dark.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/brand/druido-wordmark-light.png">
  <img alt="druido" src="assets/brand/druido-wordmark-light.png" width="260">
</picture>

# druido

Official Python SDK for **Druido** — one API for code-execution sandboxes routed across Docker, E2B, Daytona, and more.

- Synchronous (`Druido`) and asynchronous (`AsyncDruido`) clients with connection pooling
- Full HTTP v1 API coverage: sandboxes, command execution (collected + SSE streaming), files (text, bytes, streaming), provider health/capabilities, and analytics stats
- Single lightweight runtime dependency (`httpx`)
- Strict static typing (`py.typed`, Python 3.10+)

## Install

```sh
pip install druido
# or: uv add druido
```

## Quickstart

```sh
export DRUIDO_API_KEY=drd_...
export DRUIDO_BASE_URL=http://127.0.0.1:8080   # default
```

### Synchronous

```python
from druido import Druido, NetworkOptions, RoutingOptions

with Druido(default_routing=RoutingOptions(strategy="cheapest")) as client:
    with client.sandboxes.create(
        template="base",
        cpu=2,
        memory_mb=1024,
        timeout=300,  # seconds
        env={"PYTHONUNBUFFERED": "1"},
        metadata={"job": "eval-42"},
        workload_type="python-eval",
        network=NetworkOptions(egress="none"),
    ) as sb:
        print(sb.id, "running on", sb.provider)

        sb.files.write("/tmp/main.py", "print(42)\n")
        text = sb.files.read_text("/tmp/main.py")

        res = sb.exec(
            "python3 /tmp/main.py",
            timeout=30,  # seconds; 0 = no limit (up to 24h)
            on_stdout=lambda chunk: print(chunk, end="", flush=True),
        )
        print("exit:", res.exit_code)
```

### Asynchronous

```python
import asyncio
from druido import AsyncDruido


async def main() -> None:
    async with AsyncDruido() as client:
        async with await client.sandboxes.create(timeout=120) as sb:
            await sb.files.write("/tmp/app.py", "print('hello')\n")
            res = await sb.exec("python3 /tmp/app.py", check=True)
            print(res.stdout)


asyncio.run(main())
```

## Configuration

| Option | Environment | Default |
| --- | --- | --- |
| `api_key` | `DRUIDO_API_KEY` | none (required) |
| `base_url` | `DRUIDO_BASE_URL` | `http://127.0.0.1:8080` |
| `request_timeout` | — | `60.0` seconds (`0` or `None` disables) |
| `create_timeout` | — | `300.0` seconds (`0` or `None` disables) |
| `retries` | — | `2` (idempotent `GET` network errors only) |
| `headers` | — | `{}` |
| `default_routing` | — | `None` |
| `default_workload_type` | — | `None` |
| `http_client` / `transport` | — | managed `httpx.Client` / `httpx.AsyncClient` |

All timeouts across the SDK are in **seconds**.

## API Overview

### Sandboxes

```python
sb = client.sandboxes.create(template="base", timeout=300)
sb = client.sandboxes.connect(sb.id, timeout=600)  # rejects ended; extends only if longer
info = client.sandboxes.get(sb.id)  # works for running, stopped, and ended
items = client.sandboxes.list(state="running", provider="docker", limit=100)
client.sandboxes.set_timeout(sb.id, 600)
client.sandboxes.delete(sb.id, missing_ok=True)
```

Using a `Sandbox` as a context manager (`with client.sandboxes.create() as sb:`) destroys the sandbox on exit without closing the parent `Druido` client's HTTP pool.

### Commands (`sb.exec`)

- Runs under `shell="auto"` by default (login `bash -l -c` where installed, POSIX `sh -c` fallback on minimal images like Alpine); pass `shell="sh"` or `shell="bash"` to force one.
- **Returns `ExecResult` directly even on non-zero exit codes** (`check=False` default). Pass `check=True` to raise `CommandExitError` (carrying `.result`, `.exit_code`, `.stdout`, `.stderr`, `.duration_ms`, `.stdout_truncated`, `.stderr_truncated`, `.provider`, `.compute_generation`, `.recovered`).
- Pass `idempotent=True` to opt into rollback-and-replay on mid-exec compute loss when `checkpoint_before_exec=True`.
- Pass `on_stdout`, `on_stderr`, `on_migrated`, or `on_retry` to switch to Server-Sent Events streaming (`Accept: text/event-stream`). Both sync and async callbacks are supported in `AsyncSandbox.exec()`.

### Volumes (`client.volumes`) & Portability

```python
from druido import MountRequest, PortabilityPolicy

vol = client.volumes.create(name="agent-state", backend="archil", region="us-east-1")
client.volumes.write_file(vol.id, "config.json", '{"ready": true}')
entries = client.volumes.list_files(vol.id)
data = client.volumes.read_file(vol.id, "config.json")

ckpt = client.volumes.create_checkpoint(vol.id, "pre-run")
checkpoints = client.volumes.list_checkpoints(vol.id)
fork = client.volumes.create(from_volume_id=vol.id, from_checkpoint=ckpt.name)

with client.sandboxes.create(
    mounts=[MountRequest(volume_id=vol.id, path="/workspace", mode="rw_exclusive")],
    portability=PortabilityPolicy(auto_failover=True, sync_after_exec=True),
) as sb:
    migrated = sb.migrate(exclude_current=True)
    recovered = sb.recover(timeout=300, restore_checkpoint=ckpt.name)

client.volumes.sync(vol.id)
client.volumes.delete(vol.id, force=False)
```

### Files (`sb.files`)

```python
sb.files.write("/tmp/data.json", '{"ok": true}')
sb.files.write("/tmp/blob.bin", b"\x00\x01\x02")
text = sb.files.read_text("/tmp/data.json")
raw = sb.files.read_bytes("/tmp/blob.bin")
with sb.files.stream("/tmp/large.bin") as chunks:
    for chunk in chunks:
        ...
```

### Providers & Stats

```python
providers = client.providers.list(window=3600)
stats = client.stats.get(group_by=["provider", "workload_type", "label"])
overall = client.stats.get(group_by=[])  # single overall group
health = client.health()
```

## Error Hierarchy

Every error inherits from `DruidoError` and carries `code`, `error_class`, `status_code`, and `request_id`:

- `AuthenticationError` (`unauthorized` / 401)
- `InvalidArgumentError` (`invalid_argument`, `unsupported`, `template_unavailable` / 400, 413)
- `NotFoundError` (404)
  - `SandboxNotFoundError` (`sandbox_not_found`)
  - `SandboxFileNotFoundError` (`not_found`)
  - `VolumeNotFoundError` (`volume_not_found`)
- `ConflictError` (`conflict` / 409 — sandbox is stopped)
  - `VolumeAttachedError` (`volume_attached` — volume attached to a running sandbox)
  - `ComputeLostRecoveredError` (`compute_lost_recovered` — carries parsed `.recovery: RecoveryDetails | None`)
- `DruidoTimeoutError` (`timeout`, `request_timeout` / 504)
  - `CommandTimeoutError` (`command_timeout` — command exceeded its `timeout`)
- `ProviderError` (`provider_error` / 502)
  - `MountFailedError` (`mount_failed` — attaching/mounting a volume failed)
- `NoCandidatesError` (`no_candidates` / 503)
- `CommandExitError` (`exit_code` — raised when `sb.exec(..., check=True)` exits non-zero)
- `APIConnectionError` (`network_error`)
- `StreamError` (`stream_error`)

## Safety & Transport Semantics

- **Fail-closed egress:** When `network=NetworkOptions(egress="none")` is requested, `sandboxes.create()` verifies the server echoed `network.egress == "none"`; otherwise it destroys the sandbox and raises `DruidoError(code="unsupported")`.
- **Retry safety:** Only idempotent `GET` requests (`health`, `sandboxes.get`, `sandboxes.list`, `volumes.get`, `volumes.list`, `volumes.list_checkpoints`, `volumes.read_file`, `volumes.list_files`, `files.read_*`, `files.stream`, `providers.list`, `stats.get`) retry on transport-level network errors. Creates, execs, migrations, recoveries, syncs, checkpoint creates, file writes, timeout updates, and deletes are never retried.

## Development

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests examples
uv run pytest tests/ --ignore=tests/integration -v
```

To run integration tests against a running Druido server:

```sh
DRUIDO_TEST_BASE_URL=http://127.0.0.1:8080 DRUIDO_TEST_API_KEY=drd_... uv run pytest tests/integration -v
```
