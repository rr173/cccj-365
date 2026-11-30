"""Test harness: launches the real manager as an independent subprocess and
talks to it exactly like external clients would (raw TCP for the business
protocol, HTTP for the admin API).
"""
from __future__ import annotations

import json
import os
import select
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))
MANAGER = PROJECT / "manager.py"


def find_free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class ManagerProcess:
    def __init__(self, state_dir: Path, front_port: int, http_port: int,
                 required_probes: int, proc: subprocess.Popen):
        self.state_dir = state_dir
        self.front_port = front_port
        self.http_port = http_port
        self.required_probes = required_probes
        self.proc = proc
        self.http = httpx.Client(base_url=f"http://127.0.0.1:{http_port}", timeout=30)

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.http_port}"

    def wait_healthy(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"manager exited early rc={self.proc.returncode}\n"
                                   f"{self.tail_logs()}")
            try:
                r = self.http.get("/healthz")
                if r.status_code == 200 and r.json()["ready"]:
                    return
            except httpx.HTTPError as exc:
                last = exc
            time.sleep(0.1)
        raise RuntimeError(f"manager never became healthy: {last}")

    def tail_logs(self) -> str:
        out = []
        for name in ("manager.log",):
            p = self.state_dir / name
            if p.exists():
                out.append(f"--- {name} ---\n" + p.read_text()[-3000:])
        for p in sorted(self.state_dir.glob("worker-*.log")):
            out.append(f"--- {p.name} ---\n" + p.read_text()[-2000:])
        return "\n".join(out)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.http.close()


def _manager_env() -> dict:
    env = os.environ.copy()
    # The manager needs FastAPI/uvicorn; workers need only the stdlib.
    env["PYTHONUNBUFFERED"] = "1"
    return env


def start_manager(state_dir: Path, required_probes: int = 2,
                  front_port: int | None = None,
                  http_port: int | None = None) -> ManagerProcess:
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    front_port = front_port or find_free_port()
    http_port = http_port or find_free_port()
    proc = subprocess.Popen(
        [
            sys.executable, str(MANAGER),
            "--state-dir", str(state_dir),
            "--host", "127.0.0.1",
            "--port", str(front_port),
            "--http-port", str(http_port),
            "--required-probes", str(required_probes),
        ],
        env=_manager_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    mp = ManagerProcess(state_dir, front_port, http_port, required_probes, proc)
    try:
        mp.wait_healthy()
    except Exception:
        mp.stop()
        raise
    return mp


class BizClient:
    """Newline-JSON client over a real TCP connection.

    Uses select()-based line buffering rather than socket.makefile(),
    because Python's SocketIO enters a sticky error state after a timeout,
    which would break later reads on the same connection.
    """

    def __init__(self, port: int, timeout: float = 10.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setblocking(False)
        self.timeout = timeout
        self._buf = b""

    def send_raw(self, obj: dict) -> None:
        self.sock.sendall((json.dumps(obj) + "\n").encode())

    def read_line(self, timeout: float | None = None) -> dict:
        timeout = self.timeout if timeout is None else timeout
        deadline = time.time() + timeout
        while b"\n" not in self._buf:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TimeoutError("read_line timed out")
            readable, _, _ = select.select([self.sock], [], [], min(remaining, 1.0))
            if not readable:
                continue
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("connection closed by peer")
            self._buf += chunk
        line, self._buf = self._buf.split(b"\n", 1)
        return json.loads(line.decode())

    def request(self, rid: str, content: str, timeout: float | None = None) -> dict:
        self.send_raw({"id": rid, "content": content})
        return self.read_line(timeout)

    def ack(self, rid: str) -> dict:
        self.send_raw({"type": "ack", "id": rid})
        return self.read_line()

    def expect_eof(self, timeout: float = 5.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            readable, _, _ = select.select([self.sock], [], [], min(timeout, 1.0))
            if not readable:
                continue
            chunk = self.sock.recv(64)
            if chunk == b"":
                return True
            self._buf += chunk
        return False

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


@pytest.fixture
def manager(tmp_path):
    mp = start_manager(tmp_path / "state")
    try:
        yield mp
    finally:
        mp.stop()
        # The manager deliberately keeps workers alive across its own
        # restart.  For test teardown we reap only the incarnations this
        # harness started, identified by (pid, start_time) so a recycled
        # pid is never signaled.
        import sqlite3
        db_path = mp.state_dir / "manager.sqlite3"
        if db_path.exists():
            conn = sqlite3.connect(db_path)
            for pid, start_time in conn.execute(
                "SELECT pid, start_time FROM instances WHERE pid IS NOT NULL"
            ):
                from common import proc_start_time
                if proc_start_time(pid) == start_time:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
            conn.close()


def activate(mp: ManagerProcess, version: str) -> dict:
    r = mp.http.post("/activate", json={"version": version})
    assert r.status_code == 200, r.text
    return r.json()


def publish_and_probe(mp: ManagerProcess, version: str,
                      required: int | None = None) -> dict:
    body = {"version": version}
    if required is not None:
        body["required"] = required
    r = mp.http.post("/publish", json=body)
    assert r.status_code == 200, r.text
    pub = r.json()
    # Real requests against the trial's own probe listener satisfy the gate.
    inst = mp.http.get(f"/instances/{pub['trial_id']}").json()
    probe_port = inst["probe_port"]
    assert probe_port
    for i in range(pub["required"]):
        c = BizClient(probe_port)
        reply = c.request(f"probe-{pub['id']}-{i}", f"probe payload {i}")
        assert reply["version"] == version
        c.ack(f"probe-{pub['id']}-{i}")
        c.close()
    fresh = mp.http.get(f"/publishes").json()
    row = next(p for p in fresh if p["id"] == pub["id"])
    assert row["probe_count"] >= pub["required"]
    return row


def wait_until(predicate, timeout: float = 15.0, interval: float = 0.1, label: str = ""):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # transient http/socket errors
            last = exc
        time.sleep(interval)
    raise AssertionError(f"condition not met in {timeout}s: {label} (last={last})")
