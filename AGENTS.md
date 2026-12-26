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
- **`sb.exec()` defaults:** Default `check=False` returns `ExecResult` even for non-zero exit codes; `check=True` raises `CommandExitError` carrying all fields of `ExecResult`. User exceptions thrown inside `on_stdout`, `on_stderr`, `on_migrated`, or `on_retry` callbacks must propagate unwrapped.
- **Keep `examples/` typechecked:** `mypy src tests examples` must pass whenever public signatures change.

## Code Hygiene & Minimalism

- **Caller-first types & minimal exports:** Only add public dataclasses, TypedDicts, option fields, or exports in `__init__.py` when a concrete caller/endpoint uses them. Keep internal helpers prefixed with `_` unless shared across `src/druido/` modules.
- **Validate once at boundaries, trust internal invariants:** Enforce defaults and input validation at public call ingress (`_parse.py` coercers and validators). Do not re-check already-validated invariants inside private helpers.
- **Hoist shared logic between sync and async:** Put request builders, validators, parsers, and SSE payload decoders in `_parse.py` / `_http.py` so `_sync.py` and `_async.py` stay thin mirrors rather than duplicating logic.
- **No one-time helpers, fold 3x repetition:** Inline single-use wrappers and fold repeated parameter/validation/parsing blocks across sibling resources (`Sandboxes`, `Volumes`, `Async*`).
- **Non-redundant tests:** Assert each invariant once at its owning layer (`test_spec_check.py`, `test_errors.py`, `test_sse.py`, `test_client.py`, `test_async_client.py`) rather than re-testing identically everywhere.
- **Pre-commit diff gate:** Before committing, scan `git diff main` once (on multi-file changes with 5+ files or new resources, run the `diff-simplification-gate` skill) specifically to (1) delete unused exports, fields, and single-use wrapper aliases, (2) keep internal symbols private (`_`), (3) strip redundant re-checks and double-validation loops, and (4) fold 3x repeated sync/async/test boilerplate.

## Comment Discipline

- **Comments are Decision Records only:** Comment only to capture non-obvious *why*, invariants, security/fail-closed rules, wire/protocol quirks, or defaults/bounds not visible from the code.
- **No tautologies or banners:** Never write comments that restate the symbol name, signature, or next line, and avoid ASCII section banners (`# ---- ... ----`).
- **No excuse comments:** Never rationalize a bug, swallowed error, or missing validation in a comment — fix the defect instead.
- **Keep comments in sync with code:** Update or delete adjacent comments and docstrings whenever behavior, defaults, schemas, or error mappings change. Never leave PR/migration archaeology in comments.
