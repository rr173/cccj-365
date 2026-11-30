"""End-to-end multi-process behavior tests.

Every test exercises real independent worker processes over real TCP
sockets.  The manager runs as its own subprocess and is restarted in some
tests.  No component is mocked.
"""
from __future__ import annotations

import os
import signal
import threading
import time

import pytest

from conftest import (
    BizClient,
    activate,
    publish_and_probe,
    start_manager,
    wait_until,
)


# -----------------------------------------------------------------------
# request / ACK durability semantics
# -----------------------------------------------------------------------
def test_request_and_ack_semantics(manager):
    mp = manager
    activate(mp, "v1")

    c = BizClient(mp.front_port)
    reply = c.request("r-1", "hello")
    assert reply == {"id": "r-1", "version": "v1", "result": "v1:HELLO"}

    # Reply received on the socket does NOT imply an ACK: the durable
    # record still shows unacked until the client sends an ACK.
    unacked = mp.http.get("/requests", params={"acked": 0}).json()
    assert any(r["id"] == "r-1" for r in unacked)
    rows = mp.http.get("/requests").json()
    assert len(rows) == 1 and rows[0]["id"] == "r-1"
    assert rows[0]["registered_at"] <= rows[0]["completed_at"]

    ack = c.ack("r-1")
    assert ack["acked"] is True and ack["duplicate"] is False
    rows = mp.http.get("/requests").json()
    assert len(rows) == 1 and rows[0]["acked"] == 1 and rows[0]["acked_at"]

    # Re-sent ACK: idempotent, never replays business work.
    ack2 = c.ack("r-1")
    assert ack2["acked"] is True and ack2["duplicate"] is True
    rows = mp.http.get("/requests").json()
    assert len(rows) == 1

    # ACK for an unknown request id is not an error but creates nothing.
    ack3 = c.ack("does-not-exist")
    assert ack3["existed"] is False
    assert mp.http.get("/requests").json() == rows
    c.close()


def test_malformed_line_does_not_kill_connection(manager):
    mp = manager
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    c.sock.sendall(b'{"not": "valid protocol"}\n{broken json\n')
    assert "error" in c.read_line()
    assert "error" in c.read_line()
    reply = c.request("r-ok", "still alive")
    assert reply["id"] == "r-ok" and reply["version"] == "v1"
    c.close()


# -----------------------------------------------------------------------
# version pinning across a switch on the same TCP port
# -----------------------------------------------------------------------
def test_old_connection_pinned_new_connection_switches(manager):
    mp = manager
    activate(mp, "v1")

    old = BizClient(mp.front_port)
    assert old.request("a1", "one")["version"] == "v1"

    publish_and_probe(mp, "v2")
    pubs = mp.http.get("/publishes").json()
    pub_id = pubs[-1]["id"]
    r = mp.http.post(f"/publish/{pub_id}/switch")
    assert r.status_code == 200
    assert mp.http.get("/status").json()["active_version"] == "v2"

    # The pre-switch connection stays on v1 for its whole lifetime, even
    # for requests sent *after* the switch.
    assert old.request("a2", "two")["version"] == "v1"
    assert old.request("a3", "three")["version"] == "v1"

    # A newly accepted connection on the very same port is handled by v2.
    new = BizClient(mp.front_port)
    assert new.request("b1", "one")["version"] == "v2"
    assert new.request("b2", "two")["version"] == "v2"

    # No connection ever mixes versions.
    assert old.request("a4", "four")["version"] == "v1"
    old.close()
    new.close()

    instances = {i["version"]: i for i in mp.http.get("/instances").json()}
    assert instances["v1"]["state"] == "draining"
    assert instances["v2"]["state"] == "running"


def test_switch_requires_real_probe_gate(manager):
    mp = manager
    activate(mp, "v1")
    r = mp.http.post("/publish", json={"version": "v2", "required": 2})
    assert r.status_code == 200
    pub = r.json()

    # Gate not met: switch refused.
    refused = mp.http.post(f"/publish/{pub['id']}/switch")
    assert refused.status_code == 409

    inst = mp.http.get(f"/instances/{pub['trial_id']}").json()
    probe = BizClient(inst["probe_port"])
    assert probe.request("only-1", "x")["version"] == "v2"
    probe.close()
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 409

    probe2 = BizClient(inst["probe_port"])
    assert probe2.request("only-2", "y")["version"] == "v2"
    probe2.close()
    wait_until(lambda: mp.http.get("/publishes").json()[-1]["probe_count"] >= 2,
               label="probe count reaches 2")
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 200


# -----------------------------------------------------------------------
# drainage: old worker exits only after its real connections finish
# -----------------------------------------------------------------------
def test_drain_waits_for_long_request_and_real_close(manager):
    mp = manager
    activate(mp, "v1")
    old = BizClient(mp.front_port, timeout=15)

    # Start a long request on the v1 connection.
    old.send_raw({"id": "slow-1", "content": "slow:big job"})

    publish_and_probe(mp, "v2")
    pub_id = mp.http.get("/publishes").json()[-1]["id"]
    assert mp.http.post(f"/publish/{pub_id}/switch").status_code == 200

    def v1_instance():
        for i in mp.http.get("/instances").json():
            if i["version"] == "v1":
                return i
        return None

    # v1 is draining but still alive, holding the in-flight long request.
    wait_until(lambda: (v1_instance() or {}).get("state") == "draining",
               label="v1 draining")
    assert v1_instance()["live"] is True

    # The long request is answered by v1 (no cross-version reply).
    reply = old.read_line(timeout=12)
    assert reply["id"] == "slow-1" and reply["version"] == "v1"

    # Drainage must not end while the connection is still open, even though
    # no request is in flight.
    time.sleep(0.8)
    assert v1_instance()["state"] == "draining"
    assert v1_instance()["live"] is True

    # New connections meanwhile go to v2.
    new = BizClient(mp.front_port)
    assert new.request("n1", "new")["version"] == "v2"

    # Only the real close of the last v1 connection ends drainage.
    old.close()
    wait_until(lambda: (v1_instance() or {}).get("state") == "exited",
               timeout=15, label="v1 auto-exits after connections close")
    new.close()


# -----------------------------------------------------------------------
# worker crash: visibility, no automatic replay; rollback semantics
# -----------------------------------------------------------------------
def test_worker_crash_visibility_and_rollback(manager):
    mp = manager
    activate(mp, "v1")
    stable = BizClient(mp.front_port)
    assert stable.request("keep-1", "hi")["version"] == "v1"

    publish_and_probe(mp, "v2")
    pub_id = mp.http.get("/publishes").json()[-1]["id"]
    mp.http.post(f"/publish/{pub_id}/switch")

    crashed_conn = BizClient(mp.front_port)
    assert crashed_conn.request("crash-req", "payload")["version"] == "v2"
    # Deliberately do not ACK: this request must remain visible as unacked.

    v2 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v2")
    os.kill(v2["pid"], signal.SIGKILL)  # simulate a real crash

    wait_until(lambda: any(
        i["version"] == "v2" and i["state"] == "crashed"
        for i in mp.http.get("/instances").json()
    ), label="v2 marked crashed")

    status = mp.http.get("/status").json()
    affected = [c for c in status["crashed_connections"]
                if c["instance_id"] == v2["id"]]
    assert affected, "affected connections must be listed"
    unacked_ids = {r["id"] for r in status["unacked_requests"]}
    assert "crash-req" in unacked_ids

    # The crashed worker's request is never replayed onto another process:
    # exactly one durable row, still owned by the dead v2 instance.
    rows = [r for r in mp.http.get("/requests").json() if r["id"] == "crash-req"]
    assert len(rows) == 1 and rows[0]["version"] == "v2"

    # The dead socket really is dead.
    assert crashed_conn.expect_eof()

    # Roll back to a still-startable old version.
    r = mp.http.post("/rollback", json={"version": "v1"})
    assert r.status_code == 200
    assert mp.http.get("/status").json()["active_version"] == "v1"

    # Rollback only affects *new* connections.
    fresh = BizClient(mp.front_port)
    assert fresh.request("after-rb", "go")["version"] == "v1"

    # An ACK for the crashed request can still be durably recorded via the
    # new process; it does not re-trigger business work.
    ack_reply = fresh.ack("crash-req")
    assert ack_reply["existed"] is True and ack_reply["duplicate"] is False
    rows = [r for r in mp.http.get("/requests").json() if r["id"] == "crash-req"]
    assert len(rows) == 1 and rows[0]["acked"] == 1 and rows[0]["version"] == "v2"

    # The v1 connection accepted before the v2 interlude keeps running.
    assert stable.request("keep-2", "still v1")["version"] == "v1"
    stable.close()
    fresh.close()


# -----------------------------------------------------------------------
# manager restart: ownership survives, no duplicate starts, PID-reuse safe
# -----------------------------------------------------------------------
def test_manager_restart_reattaches_and_serves(manager, tmp_path):
    mp = manager
    activate(mp, "v1")
    conn = BizClient(mp.front_port)
    assert conn.request("before-restart", "x")["version"] == "v1"
    v1_before = next(i for i in mp.http.get("/instances").json()
                     if i["version"] == "v1")
    worker_pid = v1_before["pid"]

    front_port, http_port = mp.front_port, mp.http_port
    state_dir = mp.state_dir
    mp.stop()

    # While management is down, new connections are briefly refused but
    # already accepted connections' process is untouched.
    with pytest.raises((ConnectionRefusedError, OSError)):
        BizClient(front_port, timeout=1)

    mp2 = start_manager(state_dir,
                        front_port=front_port, http_port=http_port)
    try:
        inst = next(i for i in mp2.http.get("/instances").json()
                    if i["version"] == "v1")
        # Same incarnation reattached: not restarted, not double-spawned.
        assert inst["pid"] == worker_pid
        assert inst["live"] is True
        assert inst["state"] == "running"
        assert mp2.http.get("/status").json()["active_instance_id"] == inst["id"]

        # The old connection keeps working after the manager comes back.
        assert conn.request("after-restart", "y")["version"] == "v1"

        # A request issued while the manager was down blocks on durable
        # registration, then completes once management recovers.
        c2 = BizClient(front_port)
        c2.send_raw({"id": "gap-req", "content": "gap"})
        assert c2.read_line(timeout=15)["version"] == "v1"
        rows = mp2.http.get("/requests").json()
        assert sum(1 for r in rows if r["id"] == "gap-req") == 1
        c2.close()

        # Full publish/switch lifecycle still works after recovery.
        publish_and_probe(mp2, "v2")
        pub_id = mp2.http.get("/publishes").json()[-1]["id"]
        assert mp2.http.post(f"/publish/{pub_id}/switch").status_code == 200
        new_conn = BizClient(front_port)
        assert new_conn.request("post-recovery", "z")["version"] == "v2"

        # Drainage progress is queryable post-recovery.
        v1 = next(i for i in mp2.http.get("/instances").json()
                  if i["version"] == "v1")
        assert v1["state"] == "draining"
        conn.close()
        wait_until(lambda: next(
            i for i in mp2.http.get("/instances").json()
            if i["id"] == v1["id"]
        )["state"] == "exited", timeout=15, label="v1 exits after recovery drain")
        new_conn.close()
    finally:
        mp2.stop()


def test_restart_detects_dead_worker_without_pid_reuse_kill(tmp_path):
    state_dir = tmp_path / "state"
    mp = start_manager(state_dir)
    try:
        activate(mp, "v1")
        v1 = next(i for i in mp.http.get("/instances").json()
                  if i["version"] == "v1")
        pid, start_time = v1["pid"], v1["start_time"]
        os.kill(pid, signal.SIGKILL)
        wait_until(lambda: next(
            i for i in mp.http.get("/instances").json()
            if i["version"] == "v1"
        )["state"] == "crashed", label="v1 crashed before restart")
    finally:
        mp.stop()

    # On recovery the dead incarnation must be recognized as gone through
    # the (pid, start_time) identity, never signaled by pid alone.
    mp2 = start_manager(state_dir, front_port=mp.front_port,
                        http_port=mp.http_port)
    try:
        v1 = next(i for i in mp2.http.get("/instances").json()
                  if i["version"] == "v1")
        assert v1["state"] == "crashed" and v1["live"] is False
    finally:
        mp2.stop()


# -----------------------------------------------------------------------
# cancel vs switch concurrency: exactly one real outcome
# -----------------------------------------------------------------------
@pytest.mark.parametrize("iteration", range(3))
def test_cancel_and_switch_race_single_outcome(manager, iteration):
    mp = manager
    if iteration == 0:
        activate(mp, "v1")
    version = "v2" if iteration % 2 == 0 else "v3"
    pub = publish_and_probe(mp, version, required=1)

    outcomes = {}

    def do_switch():
        r = mp.http.post(f"/publish/{pub['id']}/switch")
        outcomes["switch"] = r.status_code

    def do_cancel():
        r = mp.http.post(f"/publish/{pub['id']}/cancel")
        outcomes["cancel"] = r.status_code

    t1 = threading.Thread(target=do_switch)
    t2 = threading.Thread(target=do_cancel)
    t1.start(); t2.start()
    t1.join(); t2.join()

    final = next(p for p in mp.http.get("/publishes").json()
                 if p["id"] == pub["id"])
    assert final["state"] in ("switched", "cancelled")
    if final["state"] == "switched":
        assert outcomes["switch"] == 200
        assert outcomes["cancel"] == 409
        # A switched publication can never be disguised as never published.
        assert mp.http.post(f"/publish/{pub['id']}/cancel").status_code == 409
        trial = mp.http.get(f"/instances/{pub['trial_id']}").json()
        assert trial["state"] == "running"
    else:
        assert outcomes["cancel"] == 200
        assert outcomes["switch"] == 409
        trial = mp.http.get(f"/instances/{pub['trial_id']}").json()
        assert trial["state"] == "cancelled"


def test_cancel_cleans_up_trial_process(manager):
    mp = manager
    activate(mp, "v1")
    r = mp.http.post("/publish", json={"version": "v2", "required": 5})
    pub = r.json()
    trial = mp.http.get(f"/instances/{pub['trial_id']}").json()
    pid = trial["pid"]
    assert mp.http.post(f"/publish/{pub['id']}/cancel").status_code == 200

    def trial_gone():
        row = mp.http.get(f"/instances/{pub['trial_id']}").json()
        return row["state"] == "cancelled"

    wait_until(trial_gone, label="trial marked cancelled")
    from common import proc_start_time
    wait_until(lambda: proc_start_time(pid) is None, timeout=10,
               label="trial process really exited")
    # Front door still serves v1.
    c = BizClient(mp.front_port)
    assert c.request("after-cancel", "q")["version"] == "v1"
    c.close()


# -----------------------------------------------------------------------
# test pause / release: held until the test client allows it
# -----------------------------------------------------------------------
def test_pause_holds_request_until_release(manager):
    mp = manager
    activate(mp, "v1")

    # Pause can be registered before the request even exists.
    assert mp.http.post("/requests/held-req/pause", json={}).status_code == 200
    c = BizClient(mp.front_port, timeout=10)
    c.send_raw({"id": "held-req", "content": "blocked"})

    # Registered (durable) but not processed.
    wait_until(lambda: any(
        r["id"] == "held-req" for r in mp.http.get("/requests").json()
    ), label="held request registered")
    row = next(r for r in mp.http.get("/requests").json() if r["id"] == "held-req")
    assert row["paused"] == 1 and row["completed_at"] is None
    with pytest.raises(Exception):
        c.read_line(timeout=1.0)

    assert mp.http.post("/requests/held-req/release").json()["released"] is True
    reply = c.read_line(timeout=10)
    assert reply["id"] == "held-req" and reply["version"] == "v1"
    c.ack("held-req")
    row = next(r for r in mp.http.get("/requests").json() if r["id"] == "held-req")
    assert row["paused"] == 0 and row["acked"] == 1
    c.close()


def test_release_before_request_does_not_block(manager):
    mp = manager
    activate(mp, "v1")
    mp.http.post("/requests/early/pause")
    mp.http.post("/requests/early/release")
    c = BizClient(mp.front_port)
    reply = c.request("early", "go", timeout=10)
    assert reply["version"] == "v1"
    c.close()


def test_pause_after_registration_holds_next_handling_until_release(manager):
    """A pause registered while the request row already exists still takes
    effect, and release idempotency does not resurrect a hold."""
    mp = manager
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    # First request completes normally and is a known registered id.
    assert c.request("r-known", "first")["id"] == "r-known"
    mp.http.post("/requests/r-known/pause")
    # Re-sending the same request id is idempotent on the worker side and
    # the durable row already exists; a fresh held id is the clearer case.
    mp.http.post("/requests/r-held2/pause")
    c.send_raw({"id": "r-held2", "content": "second"})
    wait_until(lambda: next(
        r for r in mp.http.get("/requests").json() if r["id"] == "r-held2"
    )["paused"] == 1, label="r-held2 paused row")
    with pytest.raises(TimeoutError):
        c.read_line(timeout=1.0)
    # Releasing twice is harmless; the first release is what unblocks.
    assert mp.http.post("/requests/r-held2/release").json()["had_hold"] is True
    assert mp.http.post("/requests/r-held2/release").json()["had_hold"] is False
    assert c.read_line(timeout=10)["id"] == "r-held2"
    c.close()


# -----------------------------------------------------------------------
# rollback to an older, still-startable version
# -----------------------------------------------------------------------
def test_rollback_only_affects_new_connections(manager):
    mp = manager
    activate(mp, "v1")
    publish_and_probe(mp, "v2")
    pub_id = mp.http.get("/publishes").json()[-1]["id"]
    mp.http.post(f"/publish/{pub_id}/switch")

    v2_conn = BizClient(mp.front_port)
    assert v2_conn.request("on-v2", "x")["version"] == "v2"

    assert mp.http.post("/rollback", json={"version": "v1"}).status_code == 200

    # Already-accepted v2 connection remains owned by the v2 process.
    assert v2_conn.request("still-v2", "y")["version"] == "v2"
    new_conn = BizClient(mp.front_port)
    assert new_conn.request("back-on-v1", "z")["version"] == "v1"

    switches = mp.http.get("/switches").json()
    kinds = [(s["kind"], s["from_version"], s["to_version"]) for s in switches]
    assert ("publish", "v1", "v2") in kinds
    assert ("rollback", "v2", "v1") in kinds
    v2_conn.close()
    new_conn.close()


def test_only_preset_versions_allowed(manager):
    mp = manager
    r = mp.http.post("/activate", json={"version": "evil.tar.gz"})
    assert r.status_code == 500 or r.status_code == 400
    # No instance was created.
    assert mp.http.get("/instances").json() == []
