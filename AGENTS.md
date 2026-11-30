# `druido` (Python SDK) — Agent Guide

Official Python SDK (`pip install druido`, `import druido`) for the Druido HTTP v1 API (`spec/openapi.yaml`), providing synchronous (`Druido`) and asynchronous (`AsyncDruido`) clients over `httpx`.

## Package Structure

- `spec/openapi.yaml` — Synced snapshot of the public Druido OpenAPI 3.1 contract.
- `src/druido/_models.py` — Public frozen dataclasses and `Literal` unions.
- `src/druido/_errors.py` — Typed `DruidoError` exception hierarchy and exhaustive `SERVER_ERROR_CODE_MAP`.
- `src/druido/_config.py` — Client configuration and environment variable resolution (`DRUIDO_API_KEY`, `DRUIDO_BASE_URL`).
- `src/druido/_parse.py` — Request validation/serialization, unit conversions, and RFC 3339 / response parsing.
- `src/druido/_sse.py` — Incremental WHATWG `text/event-stream` parser.
- `src/druido/_http.py`, `src/druido/_async_http.py` — Sync and async `httpx` transports.
- `src/druido/_sync.py`, `src/druido/_async.py` — Public sync (`Druido`) and async (`AsyncDruido`) clients and resources.
- `tests/test_spec_check.py` — Offline drift guard asserting `spec/openapi.yaml` enums and schemas match `_models.py` and `_errors.py`.
- `tests/integration/` — End-to-end tests targeting `DRUIDO_TEST_BASE_URL` + `DRUIDO_TEST_API_KEY`.

## Verification Commands

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests examples
uv run pytest tests/ --ignore=tests/integration -v
uv build
```

## Non-Obvious Invariants

- **Single runtime dependency (`httpx`):** Do not add extra runtime dependencies to `project.dependencies` in `pyproject.toml`. Keep models on stdlib `@dataclass(frozen=True, slots=True)` and SSE parsing in `_sse.py`.
- **Plain `timeout` in seconds everywhere:** Sandbox lifetimes (`create`, `connect`, `set_timeout`), `exec` timeouts, `providers.list(window=...)`, and HTTP timeouts (`request_timeout`, `create_timeout`) are all expressed in seconds in public signatures and converted to `timeout_s` / `timeout_ms` / `window_s` on the wire. Always reject `bool` values (since `isinstance(True, int)` is `True` in Python).
- **Never shadow Python built-in exceptions:** Use `DruidoTimeoutError` / `CommandTimeoutError` and `SandboxFileNotFoundError` (never `TimeoutError` or `FileNotFoundError`).
- **Keep `tests/test_spec_check.py` authoritative:** Whenever `spec/openapi.yaml` is updated, update `_models.py`, `_parse.py`, and `_errors.py` so `test_spec_check.py` stays green.
- **Fail-closed `network.egress == "none"`:** `sandboxes.create()` must verify the server echoed `network.egress == "none"`, otherwise destroy the sandbox best-effort and raise `DruidoError(code="unsupported")`.
- **Retry safety:** Only idempotent `GET` requests may pass `retry=True`, and only on transport-level network errors. Never retry `POST`, `PUT`, or `DELETE`, and never retry HTTP 4xx/5xx responses.
- **`sb.exec()` defaults:** Default `check=False` returns `ExecResult` even for non-zero exit codes; `check=True` raises `CommandExitError` carrying all fields of `ExecResult`. User exceptions thrown inside `on_stdout` / `on_stderr` callbacks must propagate unwrapped.
- **Keep `examples/` typechecked:** `mypy src tests examples` must pass whenever public signatures change.
