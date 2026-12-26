---
name: diff-simplification-gate
description: >-
  Runs a command-backed simplification and code-hygiene audit over a git diff
  before committing multi-file changes (5+ files or new resources/models) or
  when explicitly asked to simplify existing PRs/milestones.
---

# Diff Simplification Gate

Use this runbook to catch dead knobs, unnecessary exports, double-validation
loops, and sync/async boilerplate before committing — without drifting behavior,
error codes, security invariants, or `spec/openapi.yaml` contracts.

## Steps

1. **Scope the diff against the base branch or commit:**
   ```sh
   git diff --stat <base>
   git status --short
   ```
   Group changed files by layer (`spec/`, `src/druido/_models.py`,
   `_errors.py`, `_parse.py`, `_http.py`, `_sync.py`, `_async.py`,
   `__init__.py`, `tests/`, `examples/`).

2. **Sweep for zero-caller knobs and unnecessary exports:**
   Inspect newly added symbols in `src/druido/__init__.py` and `src/druido/`:
   ```sh
   git diff -U0 <base> -- 'src/druido/*.py' \
     | rg '^\+(def|class) [A-Za-z_]'
   ```
   For each candidate symbol, run:
   ```sh
   rg -n '<Symbol>' src/ tests/ examples/
   ```
   - Zero callers outside declaration/tests → remove unused option fields,
     helpers, or dead aliases.
   - Used only inside one module → prefix with `_`.
   - One-line alias forwarding straight to another function → delete and update
     callers.

3. **Sweep horizontally across `_sync.py`, `_async.py`, and `_parse.py` for 3x+ repetition:**
   Compare parallel implementations side by side:
   ```sh
   rg -n 'def (create|list|get|delete|sync|exec|migrate|recover|read_file|write_file|list_files)' src/druido/_sync.py src/druido/_async.py
   ```
   Look specifically for:
   - Validation, query-param assembly, or JSON body building duplicated across
     `_sync.py` and `_async.py` (hoist into `_parse.py`).
   - Repeated `isinstance(x, bool) or not isinstance(x, int)` checks across
     methods (reuse `_parse.py` validators).
   - Repeated SSE parsing/exit-event construction duplicated across `push()` and
     `end()` loops (share helper in `_http.py` or module-level helper).

4. **Sweep for double-validation and dead branches:**
   Review functions added or edited in `git diff <base>`:
   - Validate inputs once at boundary helpers in `_parse.py`; do not re-validate
     inside `_sync.py` / `_async.py` or private parsers.
   - Collapse redundant `if not x` checks when the called helper already handles
     empty inputs safely.
   - Keep `bool` rejection intact on every numeric timeout/limit/integer input.

5. **Check comment discipline:**
   Scan added comments in `git diff <base>`:
   - Keep only Decision Records (non-obvious *why*, invariants, fail-closed
     security rules, wire/SSE quirks).
   - Remove tautologies, ASCII section banners, excuse comments, and
     PR/migration archaeology.

6. **Verify zero behavior drift and net simplification:**
   Run the full verification suite:
   ```sh
   uv run ruff check .
   uv run ruff format --check .
   uv run mypy src tests examples
   uv run pytest tests/ --ignore=tests/integration -v
   uv build
   git diff --stat <base>
   ```
   Confirm Ruff, Mypy strict, all unit + `test_spec_check.py` tests, and build
   pass cleanly without altering error codes, fail-closed `egress="none"`,
   `GET`-only retry safety, or `spec/openapi.yaml` contracts.
