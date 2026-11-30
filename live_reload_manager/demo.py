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


def reap_state_dir(state_dir: Path) -> None:
    """Kill only the worker incarnations recorded in this state dir."""
    import sqlite3
    sys.path.insert(0, str(PROJECT))
    from common import proc_start_time
    db = Path(state_dir) / "manager.sqlite3"
    if not db.exists():
        return
    conn = sqlite3.connect(db)
    for pid, st in conn.execute(
        "SELECT pid, start_time FROM instances WHERE pid IS NOT NULL"
    ):
        if proc_start_time(pid) == st:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
    conn.close()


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

        # ---- (6) cross-version shared quota -------------------------------
        step(6, "shared execution quota across versions, groups, and processes")
        # A fresh state dir is cleanest for the quota narrative.
        qsd = workdir / "quota-state"
        qmp = start_manager(qsd, required_probes=1)
        try:
            qapi = qmp.http
            print("configure quota ->", qapi.put("/quota/config", json={
                "global_limit": 2,
                "groups": {"default": 1, "batch": 1},
            }).json()["global"])
            qapi.post("/activate", json={"version": "v1"}).raise_for_status()
            qfront = qmp.front_port
            # v1 connection before the switch; later a v2 connection.
            q_old = BizClient(qfront, timeout=30)
            pub2 = qapi.post("/publish", json={"version": "v2", "required": 1}).json()
            pt = qapi.get(f"/instances/{pub2['trial_id']}").json()
            pc = BizClient(pt["probe_port"])
            pc.request("qp", "probe")
            pc.close()
            wait_until(lambda: qapi.get("/publishes").json()[-1]["probe_count"] >= 1,
                       label="quota probe gate")
            qapi.post(f"/publish/{pub2['id']}/switch").raise_for_status()
            q_new = BizClient(qfront, timeout=30)

            # v1 takes the default slot; v2's default request waits on the
            # SAME pool; a batch request still proceeds (different group).
            q_old.send_raw({"id": "q-v1", "content": "slow:v1 job"})
            wait_until(lambda: [r["id"] for r in qapi.get("/quota/executing").json()]
                       == ["q-v1"], label="q-v1 granted")
            q_new.send_raw({"id": "q-v2", "content": "v2 job"})
            wait_until(lambda: "q-v2" in [r["id"] for r in qapi.get("/quota/waiting").json()],
                       label="q-v2 waits behind the v1 request")
            qb = BizClient(qfront, timeout=30)
            qb.send_raw({"id": "q-batch", "content": "batch job", "group": "batch"})
            print("v2 default request waits on the shared pool:",
                  [r["id"] for r in qapi.get("/quota/waiting").json()])
            print("batch group proceeds meanwhile ->", qb.read_line(timeout=10))
            print("v1 slow reply ->", q_old.read_line(timeout=12), "(v1)")
            print("v2 request now granted ->", q_new.read_line(timeout=12), "(v2)")

            # Cancel a queued request: never executes, original conn told.
            q_old.send_raw({"id": "q-hold", "content": "slow:hold"})
            wait_until(lambda: "q-hold" in [r["id"] for r in qapi.get("/quota/executing").json()],
                       label="q-hold granted")
            qv = BizClient(qfront, timeout=30)
            qv.send_raw({"id": "q-victim", "content": "must not run"})
            wait_until(lambda: "q-victim" in [r["id"] for r in qapi.get("/quota/waiting").json()],
                       label="q-victim waiting")
            print("cancel q-victim ->", qapi.post("/quota/requests/q-victim/cancel").json())
            print("  original connection ->", qv.read_line(timeout=5))
            print("cancel an already-granted q-hold ->",
                  qapi.post("/quota/requests/q-hold/cancel").json())
            q_old.read_line(timeout=12)
            for c in (q_old, q_new, qb, qv):
                c.close()
        finally:
            qmp.stop()
            import sqlite3
            dbp = qsd / "manager.sqlite3"
            if dbp.exists():
                conn = sqlite3.connect(dbp)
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

        # ---- (7) persistent background jobs -------------------------------
        step(7, "background jobs: receipt after commit, retry on death, shared quota")
        jsd = workdir / "job-state"
        jmp = start_manager(jsd, required_probes=1)
        try:
            japi = jmp.http
            # Accepted with no worker at all: the receipt exists because the
            # job row is already committed; the job waits durably.
            early = japi.post("/jobs", json={"id": "demo-early", "content": "hello"})
            print("accept with no worker ->", early.status_code, early.json()["status"])
            japi.post("/activate", json={"version": "v1"}).raise_for_status()
            wait_until(lambda: japi.get("/jobs/demo-early").json()["status"]
                       == "succeeded", label="job ran after activation")
            print("job result after activation ->", japi.get("/jobs/demo-early").json()["result"])
            # Lost receipt -> resubmission is idempotent, not a second run.
            again = japi.post("/jobs", json={"id": "demo-early", "content": "hello"})
            print("resubmit same params ->", again.status_code,
                  "created:", again.json()["created"])
            conflict = japi.post("/jobs", json={"id": "demo-early", "content": "other"})
            print("resubmit different content ->", conflict.status_code)

            # Jobs and TCP requests share one quota; arrival order decides.
            japi.put("/quota/config",
                     json={"groups": {"default": 1}, "global_limit": 1}).raise_for_status()
            japi.post("/jobs", json={"id": "demo-quota-job", "content": "slow:job"})
            jc = BizClient(jmp.front_port, timeout=30)
            jc.send_raw({"id": "demo-tcp", "content": "quick"})
            wait_until(lambda: "demo-tcp" in
                       [r["id"] for r in japi.get("/quota/waiting").json()],
                       label="tcp waits behind job")
            print("tcp waits while job holds the single slot; in_use:",
                  japi.get("/quota").json()["global"]["in_use"])
            wait_until(lambda: japi.get("/jobs/demo-quota-job").json()["status"]
                       == "succeeded", timeout=20, label="job done")
            print("tcp reply after job released its slot ->", jc.read_line(timeout=15))
            jc.close()
        finally:
            jmp.stop()
            reap_state_dir(jsd)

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
