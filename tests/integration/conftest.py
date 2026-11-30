"""Integration test harness for running the Python SDK against a real Druido server.

Usage:
  1. Against an already running server:
       DRUIDO_TEST_BASE_URL=http://127.0.0.1:8080 DRUIDO_TEST_API_KEY=drd_... pytest tests/integration
  2. Against a local control-plane checkout (builds & spawns a throwaway server):
       DRUIDO_SERVER_REPO=/path/to/druido pytest tests/integration
     Set DRUIDO_TEST_PROVIDER=docker to test against real Docker containers (default: fake).
"""

from __future__ import annotations

import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest

_DEFAULT_API_KEY = "drd_python_sdk_integration_test"
_PASSTHROUGH_RE = re.compile(r"^(DOCKER_|E2B_|DAYTONA_|DRUIDO_DOCKER_|DRUIDO_E2B_)")


@dataclass(frozen=True, slots=True)
class ServerTarget:
    base_url: str
    api_key: str
    provider: str


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_healthy(url: str, proc: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"druido exited early with code {proc.returncode}:\n{out}")
        try:
            r = httpx.get(f"{url}/healthz", timeout=1.0)
            if r.is_success:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"druido did not become healthy at {url}")


@pytest.fixture(scope="session")
def druido_server() -> Iterator[ServerTarget]:
    provider = os.environ.get("DRUIDO_TEST_PROVIDER") or "fake"
    base_url = os.environ.get("DRUIDO_TEST_BASE_URL")
    if base_url:
        yield ServerTarget(
            base_url=base_url.rstrip("/"),
            api_key=os.environ.get("DRUIDO_TEST_API_KEY") or _DEFAULT_API_KEY,
            provider=provider,
        )
        return

    server_repo = os.environ.get("DRUIDO_SERVER_REPO")
    if not server_repo:
        pytest.skip(
            "set DRUIDO_TEST_BASE_URL (+ DRUIDO_TEST_API_KEY) or DRUIDO_SERVER_REPO "
            "to run integration tests"
        )

    go_bin = shutil.which("go")
    if not go_bin:
        pytest.skip("go toolchain not found on PATH")

    tmp_dir = Path(tempfile.mkdtemp(prefix="druido-py-it-"))
    bin_path = tmp_dir / "druido"
    proc: subprocess.Popen[str] | None = None
    try:
        subprocess.run(
            [go_bin, "build", "-o", str(bin_path), "./cmd/druido"],
            cwd=server_repo,
            check=True,
            capture_output=True,
            text=True,
            timeout=180,
        )
        port = _free_port()
        url = f"http://127.0.0.1:{port}"
        env = {k: v for k, v in os.environ.items() if _PASSTHROUGH_RE.match(k)}
        env.update(
            {
                "PATH": os.environ.get("PATH", ""),
                "HOME": os.environ.get("HOME", ""),
                "DRUIDO_DEV_API_KEY": _DEFAULT_API_KEY,
                "DRUIDO_ADDR": f"127.0.0.1:{port}",
                "DRUIDO_STORE": "memory",
                "DRUIDO_PROVIDERS": provider,
                "DRUIDO_LOG_LEVEL": "warn",
            }
        )
        proc = subprocess.Popen(
            [str(bin_path), "serve"],
            cwd=server_repo,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        _wait_healthy(url, proc)
        yield ServerTarget(base_url=url, api_key=_DEFAULT_API_KEY, provider=provider)
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        shutil.rmtree(tmp_dir, ignore_errors=True)
