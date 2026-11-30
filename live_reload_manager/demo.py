"""Runnable end-to-end demonstration of the live-reload manager.

Run:  python3 demo.py

It starts the real manager as a subprocess, drives every headline scenario
over real TCP sockets and the real HTTP admin API, and prints a narrated
transcript:

  1. old connection keeps using the old version across a switch while a new
     connection enters the new version on the same port;
  2. a long request is drained to completion (no fixed sleep) before the old
     process exits;
  3. a worker crash exposes affected connections and unacked requests, with
     no automatic replay, followed by a rollback;
  4. a manager restart reattaches the surviving worker (same pid, no
     duplicate start, PID-reuse safe) and resumes service;
  5. test pause/release of a chosen request.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT / "tests"))

import httpx  # noqa: E402

from conftest import BizClient, start_manager, wait_until  # noqa: E402


def step(n: int, title: str) -> None:
    print(f"\n=== ({n}) {title} ===")


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="live-reload-demo-"))
    sd = workdir / "state"
    print(f"state directory: {workdir}")
    mp = start_manager(sd, required_probes=2)
    api = mp.http
    try:
        # ---- bring up v1 ------------------------------------------------
        step(0, "activate preset v1")
        api.post("/activate", json={"version": "v1"}).raise_for_status()
        front = mp.front_port
        print(f"business TCP port: {front} (one port for every version)")

        # ---- (1) version pinning across a switch ------------------------
        step(1, "same-port switch: old connection pinned, new connection switches")
        old = BizClient(front)
        print("old-conn request a1 ->", old.request("a1", "one"))

        pub = api.post("/publish", json={"version": "v2", "required": 2}).json()
        trial = api.get(f"/instances/{pub['trial_id']}").json()
        print(f"trial v2 pid={trial['pid']} (separate OS process), "
              f"probe port={trial['probe_port']}")
        for i in range(2):
            pc = BizClient(trial["probe_port"])
            print("  probe ->", pc.request(f"probe-{i}", f"payload {i}"))
            pc.close()
        wait_until(lambda: api.get("/publishes").json()[-1]["probe_count"] >= 2,
                   label="probe gate reached")
        api.post(f"/publish/{pub['id']}/switch").raise_for_status()
        print("switch done; active version:", api.get("/status").json()["active_version"])

        print("old-conn request a2 AFTER switch ->", old.request("a2", "two"),
              "(still v1, same connection)")
        new = BizClient(front)
        print("new-conn request b1 ->", new.request("b1", "one"), "(v2)")
        print("old-conn request a3 ->", old.request("a3", "three"), "(still v1, no mixed version)")

        # ---- (2) drainage of a long request -----------------------------
        step(2, "drainage: long request finishes on v1, then v1 exits on real close")
        old.send_raw({"id": "slow-1", "content": "slow:long job"})
        v1 = lambda: next(i for i in api.get("/instances").json() if i["version"] == "v1")
        wait_until(lambda: v1()["state"] == "draining", label="v1 draining")
        print("v1 state while slow request in flight:", v1()["state"], "live:", v1()["live"])
        print("slow reply:", old.read_line(timeout=12))
        print("v1 still draining while connection remains open:", v1()["state"])
        old.close()
        wait_until(lambda: v1()["state"] == "exited", timeout=15, label="v1 exit")
        print("v1 exited only after the real connection closed:", v1()["state"])
        new.close()

        # ---- (3) crash visibility + rollback, no replay -----------------
        step(3, "worker crash: visibility, no replay, then rollback to v1")
        v2 = next(i for i in api.get("/instances").json() if i["version"] == "v2")
        cc = BizClient(front)
        print("crash victim request ->", cc.request("victim", "important"))
        os.kill(v2["pid"], signal.SIGKILL)
        wait_until(lambda: next(
            i for i in api.get("/instances").json() if i["id"] == v2["id"]
        )["state"] == "crashed", label="v2 crash recorded")
        status = api.get("/status").json()
        print("crashed connections:",
              [c["id"] for c in status["crashed_connections"] if c["instance_id"] == v2["id"]])
        print("unacked requests (kept, never replayed):",
              [r["id"] for r in status["unacked_requests"]])
        cc.expect_eof()

        api.post("/rollback", json={"version": "v1"}).raise_for_status()
        rb = BizClient(front)
        print("new connection after rollback ->", rb.request("post-rb", "go"), "(v1)")
        print("durable ACK of the old victim via new process ->", rb.ack("victim"))
        victim = next(r for r in api.get("/requests").json() if r["id"] == "victim")
        print("victim row still owned by v2, single row, acked:",
              victim["version"], victim["acked"])
        rb.close()

        # ---- (4) manager restart recovery --------------------------------
        step(4, "manager restart: worker reattached, no duplicate start")
        active_before = api.get("/status").json()["active_instance_id"]
        pid_before = next(i for i in api.get("/instances").json()
                          if i["id"] == active_before)["pid"]
        fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
        mp.stop()
        print("manager stopped; front port briefly refuses new connections")
        try:
            BizClient(fp, timeout=1)
        except OSError as exc:
            print("  new connection while down ->", type(exc).__name__)
        mp = start_manager(sd, front_port=fp, http_port=hp)
        api = mp.http
        inst = next(i for i in api.get("/instances").json() if i["id"] == active_before)
        print(f"reattached same incarnation pid={inst['pid']} "
              f"(expected {pid_before}), live={inst['live']}, state={inst['state']}")
        alive = BizClient(fp)
        print("request after recovery ->", alive.request("recovered", "ok"))
        alive.close()

        # ---- (5) test pause / release ------------------------------------
        step(5, "test pause holds a request until the test client releases it")
        api.post("/requests/held-demo/pause")
        hc = BizClient(fp)
        hc.send_raw({"id": "held-demo", "content": "blocked"})
        wait_until(lambda: any(r["id"] == "held-demo" for r in api.get("/requests").json()),
                   label="held request registered")
        row = next(r for r in api.get("/requests").json() if r["id"] == "held-demo")
        print("registered & paused before processing; completed_at:", row["completed_at"])
        try:
            hc.read_line(timeout=1.0)
        except TimeoutError:
            print("  no reply while paused, as expected")
        api.post("/requests/held-demo/release")
        print("after release ->", hc.read_line(timeout=10))
        hc.close()

        print("\nALL DEMO SCENARIOS COMPLETED")
        print("inspect durable state:", sd / "manager.sqlite3")
        return 0
    finally:
        mp.stop()
        # reap demo workers only
        import sqlite3
        db = sd / "manager.sqlite3"
        if db.exists():
            conn = sqlite3.connect(db)
            sys.path.insert(0, str(PROJECT))
            from common import proc_start_time
            for pid, st in conn.execute(
                "SELECT pid, start_time FROM instances WHERE pid IS NOT NULL"
            ):
                if proc_start_time(pid) == st:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except OSError:
                        pass
            conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
