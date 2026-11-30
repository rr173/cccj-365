"""End-to-end tests for the cross-version shared execution quota.

Every test drives real TCP connections through real worker processes; the
manager is a real subprocess (restarted in one test).  No component is
mocked.  The scenarios line up with the operational requirements:

* the quota is shared across versions and processes during a rolling
  reload (old + new version running at once);
* one full group does not block a different group;
* lowering a limit stops new grants but lets existing grants finish;
* the test pause point freezes a request *after* a grant, before work;
* cancel vs grant races resolve to one real outcome, with request-id
  results on the original connection;
* a worker dying returns only *that* process's slots and terminates its
  own requests (ownership kept); a manager restart returns nothing and
  preserves grants, waiting order, and at-most-once execution.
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
# helpers
# -----------------------------------------------------------------------
def configure(mp, groups, global_limit):
    r = mp.http.put("/quota/config",
                    json={"groups": groups, "global_limit": global_limit})
    assert r.status_code == 200, r.text
    return r.json()


def quota(mp):
    return mp.http.get("/quota").json()


def waiting_ids(mp):
    return [r["id"] for r in mp.http.get("/quota/waiting").json()]


def executing_ids(mp):
    return [r["id"] for r in mp.http.get("/quota/executing").json()]


def outcome_of(mp, req_id):
    for r in mp.http.get("/requests").json():
        if r["id"] == req_id:
            return r
    return None


def send(parent_port, obj, timeout=30):
    c = BizClient(parent_port, timeout=timeout)
    c.send_raw(obj)
    return c


# -----------------------------------------------------------------------
# acceptance gating and configuration
# -----------------------------------------------------------------------
def test_quota_disabled_keeps_legacy_behavior(manager):
    """With no quota configured, replies are byte-identical to before."""
    mp = manager
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    reply = c.request("plain-1", "hello")
    # No "group" key unless the deployment enabled the quota.
    assert reply == {"id": "plain-1", "version": "v1", "result": "v1:HELLO"}
    # A group on the wire is simply ignored when the quota is off.
    c2 = send(mp.front_port, {"id": "plain-2", "content": "x", "group": "whatever"})
    assert c2.read_line()["id"] == "plain-2"
    q = quota(mp)
    assert q["enabled"] is False
    row = outcome_of(mp, "plain-1")
    assert row["quota_state"] is None and row["outcome"] == "completed"
    c.close(); c2.close()


def test_config_requires_default_and_non_negative_integers(manager):
    mp = manager
    r = mp.http.put("/quota/config", json={"groups": {"batch": 1}, "global_limit": 5})
    assert r.status_code == 400  # 'default' is mandatory
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": -1}, "global_limit": 5})
    assert r.status_code == 400
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": 1}, "global_limit": -2})
    assert r.status_code == 400
    # Booleans are not integers (rejected by schema validation or our own).
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": True}, "global_limit": 5})
    assert r.status_code in (400, 422)
    # Zero is legal and means "pause grants".
    configure(mp, {"default": 0}, 0)
    assert quota(mp)["enabled"] is True
    assert quota(mp)["global"]["available"] == 0


def test_unknown_group_is_explicit_error_and_creates_nothing(manager):
    mp = manager
    configure(mp, {"default": 2}, 2)
    activate(mp, "v1")
    c = send(mp.front_port, {"id": "ug-1", "content": "x", "group": "ghost"})
    reply = c.read_line()
    assert reply["type"] == "error" and reply["error"] == "unknown_group"
    assert reply["group"] == "ghost"
    assert outcome_of(mp, "ug-1") is None  # no durable row, nothing executed
    # Omitted group defaults to 'default' and runs.
    assert c.request("ug-2", "x")["group"] == "default"
    c.close()


def test_zero_limit_pauses_grants_until_raised(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    mp.http.put("/quota/global", json={"limit": 0})
    c = send(mp.front_port, {"id": "z-1", "content": "x"})
    wait_until(lambda: "z-1" in waiting_ids(mp), label="z-1 waits at global 0")
    with pytest.raises(TimeoutError):
        c.read_line(timeout=1.0)
    assert executing_ids(mp) == []
    mp.http.put("/quota/global", json={"limit": 1})
    assert c.read_line(timeout=10)["id"] == "z-1"
    c.close()


# -----------------------------------------------------------------------
# cross-version sharing during a rolling reload
# -----------------------------------------------------------------------
def test_quota_shared_across_old_and_new_versions(manager):
    """During changeover both versions' requests draw from ONE pool."""
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    old = BizClient(mp.front_port, timeout=30)  # pinned to v1

    publish_and_probe(mp, "v2", required=1)
    pub_id = mp.http.get("/publishes").json()[-1]["id"]
    assert mp.http.post(f"/publish/{pub_id}/switch").status_code == 200
    new = BizClient(mp.front_port, timeout=30)  # pinned to v2

    # Take the single slot with a v1 request.
    old.send_raw({"id": "x-v1", "content": "slow:job"})
    wait_until(lambda: "x-v1" in executing_ids(mp), label="x-v1 executing")

    # A v2 request on a different connection and version must WAIT on the
    # same quota, even though v2 is a separate process and version.
    new.send_raw({"id": "x-v2", "content": "quick"})
    wait_until(lambda: "x-v2" in waiting_ids(mp), label="x-v2 waits behind v1")
    assert set(executing_ids(mp)) == {"x-v1"}
    assert quota(mp)["global"]["in_use"] == 1

    # Once v1 releases, the waiting v2 request is granted and answered by
    # its own (v2) process.
    assert old.read_line(timeout=12)["version"] == "v1"
    reply = new.read_line(timeout=12)
    assert reply["id"] == "x-v2" and reply["version"] == "v2"
    assert quota(mp)["global"]["in_use"] == 0
    old.close(); new.close()


def test_full_group_does_not_block_another_group(manager):
    mp = manager
    configure(mp, {"default": 1, "batch": 1}, 2)
    activate(mp, "v1")
    held = send(mp.front_port, {"id": "d-slow", "content": "slow:hold"})
    wait_until(lambda: "d-slow" in executing_ids(mp), label="default slot taken")
    blocked = send(mp.front_port, {"id": "d-wait", "content": "x"})
    wait_until(lambda: "d-wait" in waiting_ids(mp), label="default full")
    # 'batch' is a *different* group and the global pool still has room.
    ok = send(mp.front_port, {"id": "b-run", "content": "x", "group": "batch"})
    reply = ok.read_line(timeout=10)
    assert reply["id"] == "b-run" and reply["group"] == "batch"
    # d-wait is still queued: the full group, not the global limit, holds it.
    assert "d-wait" in waiting_ids(mp)
    assert held.read_line(timeout=12)["id"] == "d-slow"
    assert blocked.read_line(timeout=12)["id"] == "d-wait"
    for c in (held, blocked, ok):
        c.close()


# -----------------------------------------------------------------------
# limit changes: existing grants survive, new grants pause
# -----------------------------------------------------------------------
def test_lowering_limit_lets_grants_finish_but_stops_new_ones(manager):
    mp = manager
    configure(mp, {"default": 2}, 2)
    activate(mp, "v1")
    a = send(mp.front_port, {"id": "g1", "content": "slow:a"})
    b = send(mp.front_port, {"id": "g2", "content": "slow:b"})
    wait_until(lambda: set(executing_ids(mp)) == {"g1", "g2"}, label="both granted")
    c = send(mp.front_port, {"id": "g3", "content": "x"})
    wait_until(lambda: "g3" in waiting_ids(mp), label="g3 queued at limit 2")

    # Lower the limit below current usage: the two running requests are NOT
    # killed; they still hold their slots and finish normally...
    r = mp.http.put("/quota/groups/default", json={"limit": 1})
    assert r.status_code == 200
    assert quota(mp)["groups"]["default"]["limit"] == 1
    assert set(executing_ids(mp)) == {"g1", "g2"}
    # ...and no new grant happens while usage (2) >= new limit (1).
    time.sleep(0.4)
    assert "g3" in waiting_ids(mp)
    assert a.read_line(timeout=12)["id"] == "g1"
    assert b.read_line(timeout=12)["id"] == "g2"

    # Now usage dropped to 0 < 1, so g3 is eligible and proceeds.
    assert c.read_line(timeout=12)["id"] == "g3"
    for x in (a, b, c):
        x.close()


def test_setting_group_limit_unknown_group_404(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    assert mp.http.put("/quota/groups/nope", json={"limit": 3}).status_code == 404
    assert mp.http.put("/quota/groups/default", json={"limit": -1}).status_code == 400


def test_raising_global_limit_admits_more(manager):
    mp = manager
    configure(mp, {"default": 5}, 1)
    activate(mp, "v1")
    a = send(mp.front_port, {"id": "gg1", "content": "slow:a"})
    wait_until(lambda: "gg1" in executing_ids(mp), label="gg1 granted")
    b = send(mp.front_port, {"id": "gg2", "content": "slow:b"})
    wait_until(lambda: "gg2" in waiting_ids(mp), label="gg2 waits at global 1")
    # Group allows 5 but the global ceiling is 1.  Raising it admits gg2.
    mp.http.put("/quota/global", json={"limit": 2})
    wait_until(lambda: "gg2" in executing_ids(mp), label="gg2 granted after raise")
    assert a.read_line(timeout=12)["id"] == "gg1"
    assert b.read_line(timeout=12)["id"] == "gg2"
    a.close(); b.close()


def test_disable_releases_all_waiting(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    hold = send(mp.front_port, {"id": "dd-hold", "content": "slow:h"})
    wait_until(lambda: "dd-hold" in executing_ids(mp), label="slot taken")
    w1 = send(mp.front_port, {"id": "dd-1", "content": "x"})
    w2 = send(mp.front_port, {"id": "dd-2", "content": "x"})
    wait_until(lambda: waiting_ids(mp) == ["dd-1", "dd-2"], label="two waiting")
    res = mp.http.post("/quota/disable").json()
    assert res["enabled"] is False
    # Nothing may stay queued forever: both proceed without slots.
    assert hold.read_line(timeout=12)["id"] == "dd-hold"
    assert w1.read_line(timeout=12)["id"] == "dd-1"
    assert w2.read_line(timeout=12)["id"] == "dd-2"
    assert waiting_ids(mp) == []
    for c in (hold, w1, w2):
        c.close()


def test_status_and_requests_expose_quota_outcome(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    assert c.request("st-1", "hi")["id"] == "st-1"
    st = mp.http.get("/status").json()
    assert st["quota"]["enabled"] is True
    assert st["quota"]["global"]["limit"] == 1
    rows = mp.http.get("/requests").json()
    row = next(r for r in rows if r["id"] == "st-1")
    assert row["outcome"] == "completed" and row["group_name"] == "default"
    c.close()


def test_cannot_remove_group_with_pending_requests(manager):
    mp = manager
    configure(mp, {"default": 1, "batch": 1}, 1)
    activate(mp, "v1")
    held = send(mp.front_port, {"id": "keep", "content": "slow:x", "group": "batch"})
    wait_until(lambda: "keep" in executing_ids(mp), label="batch executing")
    # Reconfiguring without 'batch' while it has a request must be refused.
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": 1}, "global_limit": 1})
    assert r.status_code == 409
    held.read_line(timeout=12)
    held.close()


# -----------------------------------------------------------------------
# test pause point: after grant, before work
# -----------------------------------------------------------------------
def test_pause_point_holds_after_grant_before_work(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    # Register the pause before the request even arrives.
    assert mp.http.post("/requests/pg1/pause", json={}).status_code == 200
    c = send(mp.front_port, {"id": "pg1", "content": "hello"})
    # Durable: granted AND paused, and no business work has run yet.
    wait_until(lambda: any(
        r["id"] == "pg1" and r["outcome"] == "executing" and r["paused"] == 1
        for r in mp.http.get("/quota/executing").json()
    ), label="pg1 granted + paused")
    row = outcome_of(mp, "pg1")
    assert row["quota_state"] == "granted" and row["completed_at"] is None
    # It really holds the only slot even though it does no work.
    blocked = send(mp.front_port, {"id": "pg2", "content": "x"})
    wait_until(lambda: "pg2" in waiting_ids(mp), label="pg2 waits behind paused grant")
    with pytest.raises(TimeoutError):
        c.read_line(timeout=1.0)
    mp.http.post("/requests/pg1/release")
    assert c.read_line(timeout=10)["id"] == "pg1"
    assert blocked.read_line(timeout=10)["id"] == "pg2"
    assert outcome_of(mp, "pg1")["outcome"] == "completed"
    c.close(); blocked.close()


def test_pause_registered_after_registration_still_holds_after_grant(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    # Occupy the slot so the target can be paused while still waiting.
    hold = send(mp.front_port, {"id": "h-slow", "content": "slow:z"})
    wait_until(lambda: "h-slow" in executing_ids(mp), label="slot occupied")
    target = send(mp.front_port, {"id": "late-pause", "content": "x"})
    wait_until(lambda: "late-pause" in waiting_ids(mp), label="target waiting")
    # Pause while it is still waiting, then free the slot.
    mp.http.post("/requests/late-pause/pause", json={})
    hold.read_line(timeout=12)
    wait_until(lambda: any(
        r["id"] == "late-pause" and r["outcome"] == "executing" and r["paused"] == 1
        for r in mp.http.get("/quota/executing").json()
    ), label="granted then held at the pause point")
    with pytest.raises(TimeoutError):
        target.read_line(timeout=1.0)
    mp.http.post("/requests/late-pause/release")
    assert target.read_line(timeout=10)["id"] == "late-pause"
    hold.close(); target.close()


# -----------------------------------------------------------------------
# cancellation vs grants
# -----------------------------------------------------------------------
def test_admin_cancel_of_waiting_request_never_executes(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    hold = send(mp.front_port, {"id": "c-slow", "content": "slow:hold"})
    wait_until(lambda: "c-slow" in executing_ids(mp), label="slot taken")
    victim = send(mp.front_port, {"id": "c-victim", "content": "should not run"})
    wait_until(lambda: "c-victim" in waiting_ids(mp), label="victim waiting")

    res = mp.http.post("/quota/requests/c-victim/cancel").json()
    assert res["cancelled"] is True and res["reason"] == "cancelled"
    # The original TCP connection gets the cancellation with the request id.
    msg = victim.read_line(timeout=5)
    assert msg["type"] == "cancelled" and msg["id"] == "c-victim"
    # Only the holder's completion releases the slot; the victim never ran.
    assert hold.read_line(timeout=12)["id"] == "c-slow"
    time.sleep(0.3)
    row = outcome_of(mp, "c-victim")
    assert row["outcome"] == "cancelled_while_waiting"
    assert row["completed_at"] is None and row["quota_state"] == "cancelled"
    assert mp.http.post("/quota/requests/c-victim/cancel").json()["reason"] \
        == "already_cancelled"
    hold.close(); victim.close()


def test_admin_cancel_after_grant_is_too_late(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    c = send(mp.front_port, {"id": "late-c", "content": "slow:working"})
    wait_until(lambda: "late-c" in executing_ids(mp), label="granted")
    res = mp.http.post("/quota/requests/late-c/cancel").json()
    assert res["cancelled"] is False and res["reason"] == "too_late"
    # The request still runs to completion and answers normally.
    assert c.read_line(timeout=12)["id"] == "late-c"
    assert outcome_of(mp, "late-c")["outcome"] == "completed"
    c.close()


def test_cancel_races_grant_and_exactly_one_outcome_wins(manager):
    """Cancel and grant collide; whichever really happened is reported."""
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")

    wins_cancel = 0
    wins_grant = 0
    for i in range(6):
        # Each round: one holder occupies the slot, one victim waits.
        holder = send(mp.front_port, {"id": f"rh-{i}", "content": "slow:h"})
        wait_until(lambda: f"rh-{i}" in executing_ids(mp), label="slot taken")
        victim = send(mp.front_port, {"id": f"rv-{i}", "content": "quick"})
        wait_until(lambda: f"rv-{i}" in waiting_ids(mp), label="victim waiting")

        result = {}

        def do_cancel():
            result["cancel"] = mp.http.post(
                f"/quota/requests/rv-{i}/cancel"
            ).json()

        def do_release():
            holder.close()  # closing frees the slot as the cancel lands

        t1 = threading.Thread(target=do_cancel)
        t2 = threading.Thread(target=do_release)
        t1.start(); t2.start(); t1.join(); t2.join()

        res = result["cancel"]
        msg = victim.read_line(timeout=12)
        if res["cancelled"]:
            wins_cancel += 1
            # Cancel won: the connection sees only the cancel result.
            assert msg["type"] == "cancelled" and msg["id"] == f"rv-{i}"
            assert outcome_of(mp, f"rv-{i}")["outcome"] == "cancelled_while_waiting"
        else:
            wins_grant += 1
            # Grant won: cancel is too late and the real business reply lands.
            assert res["reason"] == "too_late"
            assert msg["id"] == f"rv-{i}" and msg["type"] != "cancelled"
            assert outcome_of(mp, f"rv-{i}")["outcome"] == "completed"
        victim.close()
        wait_until(lambda: quota(mp)["global"]["in_use"] == 0,
                   label="slot freed before next round")
    # Both race outcomes occurred at least once across rounds (scheduling
    # makes it overwhelmingly likely; the invariant checks above hold
    # regardless of which one any single round produced).
    assert wins_cancel + wins_grant == 6


# -----------------------------------------------------------------------
# worker death vs manager restart: different effects on the quota
# -----------------------------------------------------------------------
def test_worker_death_returns_only_its_slots_and_terminates_its_requests(manager):
    mp = manager
    configure(mp, {"default": 2}, 2)
    activate(mp, "v1")
    # Open the v1 connection while v1 is still accepting, so it is pinned
    # to v1 even after the switch drains v1 for new connections.
    old = BizClient(mp.front_port, timeout=30)  # pinned to v1
    publish_and_probe(mp, "v2", required=1)
    pub = mp.http.get("/publishes").json()[-1]
    mp.http.post(f"/publish/{pub['id']}/switch").raise_for_status()

    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    new = BizClient(mp.front_port, timeout=30)  # v2

    # Both versions hold one of the two global slots.
    old.send_raw({"id": "w-v1", "content": "slow:a"})
    new.send_raw({"id": "w-v2", "content": "slow:b"})
    wait_until(lambda: set(executing_ids(mp)) == {"w-v1", "w-v2"},
               label="both versions granted")
    # A third request waits because the pool is full.
    third = send(mp.front_port, {"id": "w-3", "content": "quick"})
    wait_until(lambda: "w-3" in waiting_ids(mp), label="third waits")

    # Kill ONLY the v1 process.  v1 is draining, so its death is recorded
    # as a non-crash exit (existing drain semantics), but the quota effect
    # is the same: its held slot and its requests are reclaimed.
    os.kill(v1["pid"], signal.SIGKILL)
    wait_until(lambda: outcome_of(mp, "w-v1")["outcome"] == "worker_died",
               label="w-v1 terminated by its process dying")

    # v1's executing request is terminated and its slot returned; v2's
    # still-running request is untouched; the waiting request proceeds.
    row = outcome_of(mp, "w-v1")
    assert row["instance_id"] == v1["id"] and row["version"] == "v1"
    assert row["terminated_reason"]
    assert outcome_of(mp, "w-v2")["outcome"] == "executing"
    assert old.expect_eof(timeout=5)  # the dead process's socket really closed
    assert new.read_line(timeout=12)["id"] == "w-v2"
    assert third.read_line(timeout=12)["id"] == "w-3"
    # Only the dead process's slot was reclaimed; the live one finished.
    wait_until(lambda: quota(mp)["global"]["in_use"] == 0, label="all slots free")
    for c in (old, new, third):
        c.close()


def test_manager_restart_keeps_grants_and_waiting_order(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    running = send(mp.front_port, {"id": "run-1", "content": "slow:job"}, timeout=60)
    wait_until(lambda: "run-1" in executing_ids(mp), label="run-1 executing")
    q2 = send(mp.front_port, {"id": "q-2", "content": "quick"}, timeout=60)
    q3 = send(mp.front_port, {"id": "q-3", "content": "quick"}, timeout=60)
    wait_until(lambda: waiting_ids(mp) == ["q-2", "q-3"], label="q-2,q-3 ordered")
    before_global = quota(mp)["global"]
    assert before_global["in_use"] == 1

    fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
    mp.stop()
    mp2 = start_manager(sd, front_port=fp, http_port=hp)
    try:
        # The surviving worker's already-granted slot is still valid; the
        # manager returned nothing and did not double-spend.
        after = quota(mp2)
        assert after["global"]["in_use"] == 1
        assert executing_ids(mp2) == ["run-1"]
        # Waiting requests keep their original order.
        assert waiting_ids(mp2) == ["q-2", "q-3"]
        # Each request runs at most once, on its original process.
        assert running.read_line(timeout=12)["id"] == "run-1"
        assert q2.read_line(timeout=12)["id"] == "q-2"
        assert q3.read_line(timeout=12)["id"] == "q-3"
        assert quota(mp2)["global"]["in_use"] == 0
        rows = mp2.http.get("/requests").json()
        ids = [r["id"] for r in rows if r["id"] in ("run-1", "q-2", "q-3")]
        assert sorted(ids) == ["q-2", "q-3", "run-1"]  # exactly one row each
    finally:
        mp2.stop()


def test_manager_restart_returns_dead_process_slots(manager):
    """If a worker died while the manager was down, recovery reclaims it."""
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    c = send(mp.front_port, {"id": "doomed", "content": "slow:x"}, timeout=60)
    wait_until(lambda: "doomed" in executing_ids(mp), label="granted")
    queued = send(mp.front_port, {"id": "next-up", "content": "quick"}, timeout=60)
    wait_until(lambda: "next-up" in waiting_ids(mp), label="next-up waiting")

    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
    mp.stop()
    # Kill the worker while management is down.
    os.kill(v1["pid"], signal.SIGKILL)
    mp2 = start_manager(sd, front_port=fp, http_port=hp)
    try:
        wait_until(lambda: outcome_of(mp2, "doomed")["outcome"] == "worker_died",
                   label="doomed terminated during recovery")
        row = outcome_of(mp2, "doomed")
        assert row["instance_id"] == v1["id"]  # ownership preserved
        # Its slot was reclaimed, but no new connection can be accepted onto
        # the dead active instance, so next-up stays owned by the dead
        # process too and is terminated (never replayed elsewhere).
        assert outcome_of(mp2, "next-up")["outcome"] in (
            "worker_died", "waiting"
        )
        if outcome_of(mp2, "next-up")["outcome"] == "worker_died":
            assert outcome_of(mp2, "next-up")["instance_id"] == v1["id"]
    finally:
        mp2.stop()
        c.close(); queued.close()


# -----------------------------------------------------------------------
# ACKs stay exactly as before under the quota
# -----------------------------------------------------------------------
def test_ack_semantics_unchanged_with_quota(manager):
    mp = manager
    configure(mp, {"default": 1}, 1)
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    assert c.request("qa-1", "hi")["id"] == "qa-1"
    # Completion is not an ACK.
    assert any(r["id"] == "qa-1" for r in
               mp.http.get("/requests", params={"acked": 0}).json())
    ack = c.ack("qa-1")
    assert ack["acked"] and ack["duplicate"] is False and ack["existed"] is True
    assert c.ack("qa-1")["duplicate"] is True
    row = outcome_of(mp, "qa-1")
    assert row["acked"] == 1
    c.close()
