"""Shared test harness: run the real service in a subprocess on a free port."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx
import pytest

WORKSPACE = Path(__file__).resolve().parent.parent
PYTHON = sys.executable


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, data_dir: str, debug: bool = True, port: int | None = None, extra_env: dict | None = None):
        self.data_dir = data_dir
        self.port = port or free_port()
        self.debug = debug
        self.extra_env = extra_env or {}
        self.proc: subprocess.Popen | None = None
        self.base = f"http://127.0.0.1:{self.port}"

    def start(self, wait: bool = True) -> "Server":
        env = dict(os.environ)
        env["NOTES_DATA_DIR"] = self.data_dir
        env["NOTES_DEBUG"] = "1" if self.debug else "0"
        env["NOTES_STALE_AFTER"] = "2"
        env["NOTES_PAUSE_TIMEOUT"] = "30"
        env.update(self.extra_env)
        env["PYTHONPATH"] = str(WORKSPACE)
        self.proc = subprocess.Popen(
            [
                PYTHON,
                "-m",
                "uvicorn",
                "notes_service.server:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--log-level",
                "warning",
            ],
            cwd=str(WORKSPACE),
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        if wait:
            self.wait_ready()
        return self

    def wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                err = self.proc.stderr.read().decode() if self.proc.stderr else ""
                raise RuntimeError(f"server exited early:\n{err}")
            try:
                r = httpx.get(self.base + "/healthz", timeout=0.5)
                if r.status_code == 200:
                    return
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(0.05)
        raise RuntimeError(f"server did not become ready: {last}")

    def stop(self, kill: bool = False) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            if kill:
                self.proc.kill()
            else:
                self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        if self.proc.stderr:
            try:
                self.proc.stderr.close()
            except Exception:
                pass
        self.proc = None

    def kill(self) -> None:
        self.stop(kill=True)

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=self.base, timeout=30.0)

    # debug control
    def pauses(self) -> list[dict]:
        r = httpx.get(self.base + "/debug/pauses", timeout=5)
        r.raise_for_status()
        return r.json()["pauses"]

    def wait_for_pause(self, point: str, tenant: str | None = None, timeout: float = 10.0) -> str:
        deadline = time.time() + timeout
        while time.time() < deadline:
            for p in self.pauses():
                if p["point"] == point and (tenant is None or p["tenant"] == tenant):
                    return p["token"]
            time.sleep(0.02)
        raise TimeoutError(f"no pause at {point} (tenant={tenant})")

    def release(self, token: str) -> None:
        r = httpx.post(self.base + "/debug/pauses/release", json={"token": token}, timeout=5)
        r.raise_for_status()


@pytest.fixture()
def data_dir():
    d = tempfile.mkdtemp(prefix="notes-test-")
    yield d


@pytest.fixture()
def server(data_dir):
    srv = Server(data_dir, debug=True).start()
    try:
        yield srv
    finally:
        srv.stop()
