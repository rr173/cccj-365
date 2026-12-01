"""End-to-end tests for job-final-state notifications (pull subscriptions).

Every test drives the real manager subprocess, real worker processes and
the real HTTP API; nothing is mocked.  The scenarios cover the promised
semantics:

* two subscriptions receive the SAME notification (same stable id) for one
  final state and claim/ack it independently, with per-subscription
  credentials;
* changing a subscription's group set redirects only future final states:
  pending deliveries are not revoked and missed ones are not backfilled,
  and creating a subscription never backfills finished jobs;
* a management-service restart preserves durable claims, lets expired
  leases be re-claimed under the same notification id with a new
  credential, and rejects expired/stale/foreign credentials;
* the first failed attempt (requeue) produces no notification, while
  termination after the retry budget produces one with the reason;
* closing a subscription abandons only its own deliveries, is permanent,
  and re-provisioning the same downstream uses a new subscription id;
* once every relevant subscription acknowledged or abandoned a
  notification, its delivery data is reclaimed while the job and its
  attempts stay queryable.
"""
from __future__ import annotations

import os
import signal
import sqlite3
import time

from conftest import activate, start_manager, wait_until


# -----------------------------------------------------------------------
# helpers
# -----------------------------------------------------------------------
def submit(mp, job_id, content, group=None):
    body = {"id": job_id, "content": content}
    if group is not None:
        body["group"] = group
    return mp.http.post("/jobs", json=body)


def job(mp, job_id):
    r = mp.http.get(f"/jobs/{job_id}")
    assert r.status_code == 200, r.text
    return r.json()


def wait_job(mp, job_id, predicate, timeout=15.0, label=""):
    return wait_until(lambda: predicate(job(mp, job_id)),
                      timeout=timeout, label=label or f"job {job_id}")


def create_sub(mp, groups, name=None):
    body = {"groups": groups}
    if name is not None:
        body["name"] = name
    r = mp.http.post("/subscriptions", json=body)
    assert r.status_code == 201, r.text
    return r.json()


def claim(mp, sub_id, limit=None, lease_seconds=None, expect=200):
    body = {}
    if limit is not None:
        body["limit"] = limit
    if lease_seconds is not None:
        body["lease_seconds"] = lease_seconds
    r = mp.http.post(f"/subscriptions/{sub_id}/claims", json=body)
    assert r.status_code == expect, r.text
    return r.json()


def ack(mp, sub_id, notification_id, token, expect=200):
    r = mp.http.post(
        f"/subscriptions/{sub_id}/acks",
        json={"notification_id": notification_id, "claim_token": token},
    )
    assert r.status_code == expect, r.text
    return r.json()


def db_counts(mp):
    """(events, deliveries) read straight from the durable SQLite file."""
    conn = sqlite3.connect(mp.state_dir / "manager.sqlite3")
    try:
        events = conn.execute("SELECT COUNT(*) FROM notification_events").fetchone()[0]
        deliveries = conn.execute(
            "SELECT COUNT(*) FROM notification_deliveries"
        ).fetchone()[0]
    finally:
        conn.close()
    return events, deliveries


# -----------------------------------------------------------------------
# two subscriptions, one final state, fully independent deliveries
# -----------------------------------------------------------------------
def test_two_subscriptions_share_one_notification_independently(manager):
    mp = manager
    activate(mp, "v1")
    sub_a = create_sub(mp, ["default"], name="archive")
    sub_b = create_sub(mp, ["default"], name="ops")
    assert sub_a["state"] == "active" and sub_a["groups"] == ["default"]

    # Sequential so the durable final-state order is deterministic.
    submit(mp, "n-job-1", "one")
    wait_job(mp, "n-job-1", lambda j: j["status"] == "succeeded")
    submit(mp, "n-job-2", "two")
    wait_job(mp, "n-job-2", lambda j: j["status"] == "succeeded")

    # A claims one at a time: a held lease never blocks OTHER
    # notifications from being claimed by parallel consumers.
    c1 = claim(mp, sub_a["id"], limit=1, lease_seconds=60)["claims"]
    c2 = claim(mp, sub_a["id"], limit=1, lease_seconds=60)["claims"]
    assert len(c1) == 1 and len(c2) == 1
    first, second = c1[0], c2[0]
    assert first["job_id"] == "n-job-1" and second["job_id"] == "n-job-2"
    assert first["notification_id"] != second["notification_id"]
    # The payload is the durable final state: result and its version.
    assert first["outcome"] == "succeeded"
    assert first["group"] == "default"
    assert first["result"] == "v1:ONE" and first["result_version"] == "v1"
    assert first["terminated_reason"] is None
    assert first["claim_token"] and first["claim_expires_at"] > time.time()
    # While A's leases are valid, the same notifications are not handed
    # out again (to A or to a parallel consumer of A).
    assert claim(mp, sub_a["id"])["claims"] == []

    # B receives the SAME notifications (same stable ids) with its own
    # independent credentials.
    b_claims = claim(mp, sub_b["id"], limit=10, lease_seconds=60)["claims"]
    assert [c["notification_id"] for c in b_claims] == [
        first["notification_id"], second["notification_id"]]
    a_tokens = {first["claim_token"], second["claim_token"]}
    assert all(c["claim_token"] not in a_tokens for c in b_claims)

    # A wrong credential changes nothing and is reported as such.
    bad = ack(mp, sub_a["id"], first["notification_id"], "0" * 32)
    assert bad["acked"] is False and bad["reason"] == "stale_token"
    # B's credential is foreign to A's delivery: equally powerless.
    cross = ack(mp, sub_a["id"], first["notification_id"],
                b_claims[0]["claim_token"])
    assert cross["acked"] is False and cross["reason"] == "stale_token"

    # A acknowledges its first delivery; B's copy of it is untouched.
    done = ack(mp, sub_a["id"], first["notification_id"], first["claim_token"])
    assert done["acked"] is True and done["reason"] == "acked"
    # A retried ack (as if the first reply had been lost) is recognized.
    again = ack(mp, sub_a["id"], first["notification_id"], first["claim_token"])
    assert again["acked"] is True and again["reason"] == "already_acked"
    # B settles the same notification on its own.
    done_b = ack(mp, sub_b["id"], first["notification_id"],
                 b_claims[0]["claim_token"])
    assert done_b["acked"] is True
    # Both subscriptions settled the first notification: its delivery data
    # is reclaimed.  The second one (still unsettled) remains.
    assert db_counts(mp) == (1, 2)

    # Finishing the second notification on both sides reclaims everything.
    assert ack(mp, sub_a["id"], second["notification_id"],
               second["claim_token"])["acked"] is True
    assert ack(mp, sub_b["id"], second["notification_id"],
               b_claims[1]["claim_token"])["acked"] is True
    assert db_counts(mp) == (0, 0)
    # The jobs and their attempts stay queryable after reclamation.
    assert job(mp, "n-job-1")["status"] == "succeeded"
    assert job(mp, "n-job-2")["result"] == "v1:TWO"
    assert len(job(mp, "n-job-1")["attempts"]) == 1


# -----------------------------------------------------------------------
# group-rule change: redirect future final states only
# -----------------------------------------------------------------------
def test_group_rule_change_redistributes_without_revoke_or_backfill(manager):
    mp = manager
    activate(mp, "v1")
    # Finished before any subscription existed: never backfilled.
    submit(mp, "r-job-0", "before")
    wait_job(mp, "r-job-0", lambda j: j["status"] == "succeeded")

    sub = create_sub(mp, ["batch"], name="archive")
    assert claim(mp, sub["id"])["claims"] == []  # no backfill of r-job-0

    submit(mp, "r-job-1", "one", group="batch")
    wait_job(mp, "r-job-1", lambda j: j["status"] == "succeeded")

    # Change the rules: from this moment only 'default' matches.
    r = mp.http.put(f"/subscriptions/{sub['id']}/groups",
                    json={"groups": ["default"]})
    assert r.status_code == 200 and r.json()["groups"] == ["default"]

    submit(mp, "r-job-2", "two", group="batch")      # matched the OLD rule
    submit(mp, "r-job-3", "three", group="default")  # matches the NEW rule
    wait_job(mp, "r-job-2", lambda j: j["status"] == "succeeded")
    wait_job(mp, "r-job-3", lambda j: j["status"] == "succeeded")

    claims = claim(mp, sub["id"], limit=10, lease_seconds=60)["claims"]
    # r-job-1 was produced under the old rule and is NOT revoked; r-job-3
    # is produced under the new rule; r-job-2 matched nobody at its final
    # moment and never appears.  Order is the durable final-state order.
    assert [c["job_id"] for c in claims] == ["r-job-1", "r-job-3"]
    for c in claims:
        assert ack(mp, sub["id"], c["notification_id"],
                   c["claim_token"])["acked"] is True
    # r-job-0 and r-job-2 never created any delivery data at all.
    assert db_counts(mp) == (0, 0)


# -----------------------------------------------------------------------
# management-service restart: durable claims, expired leases, stale tokens
# -----------------------------------------------------------------------
def test_restart_keeps_claims_and_expired_lease_gets_new_credential(manager):
    mp = manager
    activate(mp, "v1")
    sub = create_sub(mp, ["default"], name="ops")
    submit(mp, "s-job-1", "first")
    wait_job(mp, "s-job-1", lambda j: j["status"] == "succeeded")

    # A live claim is durable: it survives a management-service restart.
    lease = claim(mp, sub["id"], limit=1, lease_seconds=60)["claims"][0]
    fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
    mp.stop()
    mp = start_manager(sd, front_port=fp, http_port=hp)
    try:
        # Still leased: nobody else can take it, and its pre-restart
        # credential still acknowledges it.
        assert claim(mp, sub["id"])["claims"] == []
        ok = ack(mp, sub["id"], lease["notification_id"], lease["claim_token"])
        assert ok["acked"] is True and ok["reason"] == "acked"

        # An expired lease becomes claimable again after the restart with
        # the SAME notification id and a NEW credential.
        submit(mp, "s-job-2", "second")
        wait_job(mp, "s-job-2", lambda j: j["status"] == "succeeded")
        short = claim(mp, sub["id"], limit=1, lease_seconds=1)["claims"][0]
        fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
        mp.stop()
        mp = start_manager(sd, front_port=fp, http_port=hp)
        time.sleep(1.1)  # let the one-second lease expire
        # The expired credential itself no longer confirms anything.
        expired = ack(mp, sub["id"], short["notification_id"],
                      short["claim_token"])
        assert expired["acked"] is False and expired["reason"] == "expired"
        reclaim = claim(mp, sub["id"], limit=1, lease_seconds=60)["claims"]
        assert len(reclaim) == 1
        assert reclaim[0]["notification_id"] == short["notification_id"]
        assert reclaim[0]["claim_token"] != short["claim_token"]
        # The old credential is stale now; only the new one counts.
        stale = ack(mp, sub["id"], short["notification_id"],
                    short["claim_token"])
        assert stale["acked"] is False and stale["reason"] == "stale_token"
        final = ack(mp, sub["id"], short["notification_id"],
                    reclaim[0]["claim_token"])
        assert final["acked"] is True and final["reason"] == "acked"
        assert db_counts(mp) == (0, 0)
    finally:
        mp.stop()


# -----------------------------------------------------------------------
# termination notifies; the first failed attempt does not
# -----------------------------------------------------------------------
def test_termination_notifies_but_first_retry_does_not(manager):
    mp = manager
    activate(mp, "v1")
    sub = create_sub(mp, ["default"], name="ops")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "t-job", "slow:x")
    wait_until(lambda: job(mp, "t-job")["status"] == "taken",
               label="attempt 1 taken")
    # Kill the exact incarnation while attempt 1 is running.
    os.kill(v1["pid"], signal.SIGKILL)
    wait_until(lambda: job(mp, "t-job")["status"] == "waiting",
               label="requeued after attempt 1 death")
    # The first failed attempt only requeues the job: NO notification.
    assert claim(mp, sub["id"])["claims"] == []

    activate(mp, "v1")
    new_active = mp.http.get("/status").json()["active_instance_id"]
    wait_until(lambda: job(mp, "t-job")["status"] == "taken"
               and job(mp, "t-job")["attempt_no"] == 2,
               label="attempt 2 taken")
    inst = mp.http.get(f"/instances/{new_active}").json()
    os.kill(inst["pid"], signal.SIGKILL)
    wait_job(mp, "t-job", lambda j: j["status"] == "terminated",
             label="terminated after attempt 2 death")

    claims = claim(mp, sub["id"], limit=1, lease_seconds=60)["claims"]
    assert len(claims) == 1
    n = claims[0]
    assert n["job_id"] == "t-job" and n["group"] == "default"
    assert n["outcome"] == "terminated"
    assert n["result"] is None and n["result_version"] is None
    assert "retry exhausted" in n["terminated_reason"]
    assert ack(mp, sub["id"], n["notification_id"],
               n["claim_token"])["acked"] is True
    assert db_counts(mp) == (0, 0)


# -----------------------------------------------------------------------
# closing a subscription: permanent, scoped to that subscription only
# -----------------------------------------------------------------------
def test_close_abandons_only_that_subscription(manager):
    mp = manager
    activate(mp, "v1")
    sub_a = create_sub(mp, ["default"], name="archive")
    sub_b = create_sub(mp, ["default"], name="ops")
    submit(mp, "c-job-1", "x")
    wait_job(mp, "c-job-1", lambda j: j["status"] == "succeeded")

    r = mp.http.post(f"/subscriptions/{sub_a['id']}/close")
    assert r.status_code == 200 and r.json()["state"] == "closed"
    assert r.json()["closed_at"] is not None
    # Closing is permanent and idempotent; the id is never reusable.
    again = mp.http.post(f"/subscriptions/{sub_a['id']}/close")
    assert again.status_code == 200 and again.json()["state"] == "closed"
    assert claim(mp, sub_a["id"], expect=409)
    assert ack(mp, sub_a["id"], "ntf-none", "tok", expect=409)
    r = mp.http.put(f"/subscriptions/{sub_a['id']}/groups",
                    json={"groups": ["default"]})
    assert r.status_code == 409

    # B is unaffected: it still receives and acknowledges the notification.
    b = claim(mp, sub_b["id"], limit=1, lease_seconds=60)["claims"][0]
    assert b["job_id"] == "c-job-1"
    assert ack(mp, sub_b["id"], b["notification_id"],
               b["claim_token"])["acked"] is True
    # A abandoned + B acked: the delivery data is fully reclaimed.
    assert db_counts(mp) == (0, 0)

    # Re-provisioning the same downstream uses a NEW subscription id and
    # does not backfill jobs that finished earlier.
    sub_a2 = create_sub(mp, ["default"], name="archive")
    assert sub_a2["id"] != sub_a["id"]
    assert claim(mp, sub_a2["id"])["claims"] == []
    submit(mp, "c-job-2", "y")
    wait_job(mp, "c-job-2", lambda j: j["status"] == "succeeded")
    got = claim(mp, sub_a2["id"], limit=1, lease_seconds=60)["claims"]
    assert [c["job_id"] for c in got] == ["c-job-2"]


# -----------------------------------------------------------------------
# validation and unknown subscriptions
# -----------------------------------------------------------------------
def test_unknown_subscription_is_404(manager):
    mp = manager
    assert mp.http.get("/subscriptions/nope").status_code == 404
    assert mp.http.put("/subscriptions/nope/groups",
                       json={"groups": []}).status_code == 404
    assert mp.http.post("/subscriptions/nope/close").status_code == 404
    assert mp.http.post("/subscriptions/nope/claims", json={}).status_code == 404
    assert mp.http.post("/subscriptions/nope/acks",
                        json={"notification_id": "n", "claim_token": "t"}
                        ).status_code == 404


def test_subscription_and_claim_validation(manager):
    mp = manager
    assert mp.http.post("/subscriptions",
                        json={"groups": [""]}).status_code == 400
    assert mp.http.post("/subscriptions",
                        json={"groups": "default"}).status_code == 422
    # Duplicate group names collapse to one.
    r = mp.http.post("/subscriptions", json={"groups": ["a", "a"]})
    assert r.status_code == 201 and r.json()["groups"] == ["a"]
    sub = r.json()
    assert claim(mp, sub["id"], limit=0, expect=400)
    assert claim(mp, sub["id"], lease_seconds=0, expect=400)
    # The new subscription shows up in the list view with zero backlog.
    listed = mp.http.get("/subscriptions").json()
    assert any(s["id"] == sub["id"] and s["pending"] == 0 for s in listed)
