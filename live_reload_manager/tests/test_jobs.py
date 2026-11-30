"""End-to-end tests for persistent background jobs.

Every test drives the real manager subprocess, real worker processes and
the real HTTP API; nothing is mocked.  The scenarios cover the promised
semantics:

* the acceptance receipt is returned only after the submission is durable,
  and a resubmission after a lost response returns the existing job;
* concurrent resubmissions create exactly one job; different parameters
  conflict;
* business work is performed by the actual accepting worker process and
  the job survives version switches/rollbacks with per-attempt ownership;
* when the quota is enabled, jobs and ordinary TCP requests compete for
  the same global/group pool in durable arrival order, and a job that
  only waits for an accepting instance does not block other work;
* drain waits for a taken attempt even when the owning old process holds
  no TCP connection at all;
* worker death and manager restart have deliberately different results:
  a dead process requeues attempt 1 (terminated after attempt 2), while a
  manager restart returns nothing and keeps taken attempts and slots.
"""
from __future__ import annotations

import os
import signal
import socket
import sqlite3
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
def submit(mp, job_id, content, group=None):
    body = {"id": job_id, "content": content}
    if group is not None:
        body["group"] = group
    return mp.http.post("/jobs", json=body)


def job(mp, job_id):
    r = mp.http.get(f"/jobs/{job_id}")
    assert r.status_code == 200, r.text
    return r.json()


def job_ids(mp):
    return [j["id"] for j in mp.http.get("/jobs").json()]


def quota(mp):
    return mp.http.get("/quota").json()


def executing_ids(mp):
    return [r["id"] for r in mp.http.get("/quota/executing").json()]


def waiting_ids(mp):
    return [r["id"] for r in mp.http.get("/quota/waiting").json()]


def wait_job(mp, job_id, predicate, timeout=15.0, label=""):
    return wait_until(lambda: predicate(job(mp, job_id)),
                      timeout=timeout, label=label or f"job {job_id}")


def kill_verified(pid, start_time):
    """Kill only the exact process incarnation (PID-reuse safe)."""
    from common import proc_start_time
    if proc_start_time(pid) == start_time:
        os.kill(pid, signal.SIGKILL)


def reap_state_dir(state_dir):
    from common import proc_start_time
    db_path = state_dir / "manager.sqlite3"
    if not db_path.exists():
        return
    conn = sqlite3.connect(db_path)
    for pid, st in conn.execute(
        "SELECT pid, start_time FROM instances WHERE pid IS NOT NULL"
    ):
        if proc_start_time(pid) == st:
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
    conn.close()


# -----------------------------------------------------------------------
# acceptance, idempotent resubmission, conflicts
# -----------------------------------------------------------------------
def test_empty_deployment_accepts_job_durably_before_receipt(manager):
    """No worker at all: the job is accepted and waits durably.

    The receipt must only exist because the row is already committed, so
    reading the durable state immediately after the receipt must show it.
    """
    mp = manager
    r = submit(mp, "early-job", "hello")
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["created"] is True
    assert body["status"] == "waiting" and body["attempt_no"] == 0
    assert body["group_name"] == "default"
    # Durable before the receipt: a brand-new manager on the same SQLite
    # file (as an independent reader) sees the row already.
    conn = sqlite3.connect(mp.state_dir / "manager.sqlite3")
    row = conn.execute("SELECT status, content FROM jobs WHERE id='early-job'").fetchone()
    conn.close()
    assert row == ("waiting", "hello")
    # Nothing has run and no attempt exists yet.
    assert body["attempts"] == []

    # Activating a worker lets it pick the queued job up.
    activate(mp, "v1")
    wait_job(mp, "early-job", lambda j: j["status"] == "succeeded", label="runs after activate")
    done = job(mp, "early-job")
    assert done["result"] == "v1:HELLO"
    assert done["result_version"] == "v1"
    assert len(done["attempts"]) == 1
    assert done["attempts"][0]["state"] == "succeeded"
    assert done["attempts"][0]["version"] == "v1"


def test_resubmission_after_lost_receipt_returns_existing_job(manager):
    """The caller never saw the receipt; resending is safe and idempotent."""
    mp = manager
    activate(mp, "v1")
    first = submit(mp, "lost-reply", "payload")
    assert first.status_code == 201
    # The client "lost" it; resubmit the identical content and group.
    again = submit(mp, "lost-reply", "payload")
    assert again.status_code == 200, again.text
    body = again.json()
    assert body["created"] is False
    assert body["id"] == "lost-reply"
    # Omitted group is the same as an explicit "default".
    explicit = submit(mp, "lost-reply", "payload", group="default")
    assert explicit.status_code == 200 and explicit.json()["created"] is False
    # Exactly one durable job and exactly one attempt (executed once).
    wait_job(mp, "lost-reply", lambda j: j["status"] == "succeeded")
    assert job_ids(mp).count("lost-reply") == 1
    assert len(job(mp, "lost-reply")["attempts"]) == 1

    # The same id with different parameters is a conflict.
    diff_content = submit(mp, "lost-reply", "other payload")
    diff_group = submit(mp, "lost-reply", "payload", group="batch")
    assert diff_content.status_code == 409
    assert diff_group.status_code == 409
    # A conflict never changes the stored job.
    final = job(mp, "lost-reply")
    assert final["content"] == "payload" and final["group_name"] == "default"


def test_concurrent_resubmission_creates_exactly_one_job(manager):
    mp = manager
    activate(mp, "v1")
    results = []
    barrier = threading.Barrier(8)

    def send_one():
        barrier.wait()
        results.append(submit(mp, "race-job", "same content"))

    threads = [threading.Thread(target=send_one) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    codes = sorted(r.status_code for r in results)
    assert codes == [200] * 7 + [201]
    assert job_ids(mp).count("race-job") == 1
    wait_job(mp, "race-job", lambda j: j["status"] == "succeeded")
    assert len(job(mp, "race-job")["attempts"]) == 1


def test_job_id_space_is_separate_from_requests(manager):
    mp = manager
    activate(mp, "v1")
    c = BizClient(mp.front_port)
    assert c.request("same-id", "tcp work")["id"] == "same-id"
    # A job may reuse the id without touching the ordinary request row.
    r = submit(mp, "same-id", "job work")
    assert r.status_code == 201
    wait_job(mp, "same-id", lambda j: j["status"] == "succeeded")
    rows = mp.http.get("/requests").json()
    req = [x for x in rows if x["id"] == "same-id"]
    assert len(req) == 1 and req[0]["version"] == "v1"
    # The ACK path for ordinary requests still only sees the request row.
    assert c.ack("same-id")["existed"] is True
    assert job(mp, "same-id")["status"] == "succeeded"
    assert mp.http.get("/jobs/does-not-exist").status_code == 404
    c.close()


# -----------------------------------------------------------------------
# execution by a real worker, version pinning on switch/rollback
# -----------------------------------------------------------------------
def test_job_runs_in_real_worker_process_with_its_version(manager):
    mp = manager
    activate(mp, "v1")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    r = submit(mp, "real-job", "mixed Case")
    assert r.status_code == 201
    wait_job(mp, "real-job", lambda j: j["status"] == "succeeded")
    done = job(mp, "real-job")
    assert done["result"] == "v1:MIXED CASE"
    att = done["attempts"][0]
    # The attempt belongs to the real v1 OS process that accepted it.
    assert att["instance_id"] == v1["id"] and att["version"] == "v1"
    # Ordinary TCP requests and jobs still use separate ID spaces/APIs.
    assert mp.http.get("/requests").json() == []


def test_job_waiting_before_switch_is_taken_by_new_accepting_version(manager):
    """Queued job waits without a worker, then the switching instance takes it."""
    mp = manager
    activate(mp, "v1")
    # Occupy the deployment so the job cannot run yet: use the quota with a
    # zero global limit (jobs still get accepted, nothing may execute).
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": 1}, "global_limit": 0})
    assert r.status_code == 200
    accepted = submit(mp, "wait-for-switch", "x")
    assert accepted.status_code == 201
    assert job(mp, "wait-for-switch")["status"] == "waiting"

    # Publish + switch to v2 while the job is still queued.
    publish_and_probe(mp, "v2", required=1)
    pub = mp.http.get("/publishes").json()[-1]
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 200
    v2 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v2")

    # Freeing the pool lets the *new* accepting instance take the attempt:
    # a job is assigned at takeover time, never to the submitter.
    mp.http.put("/quota/global", json={"limit": 1})
    wait_job(mp, "wait-for-switch", lambda j: j["status"] == "succeeded")
    done = job(mp, "wait-for-switch")
    assert done["result_version"] == "v2"
    assert done["attempts"][0]["instance_id"] == v2["id"]


def test_rollback_reroutes_waiting_jobs_to_old_version(manager):
    mp = manager
    activate(mp, "v1")
    publish_and_probe(mp, "v2", required=1)
    pub = mp.http.get("/publishes").json()[-1]
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 200

    # Hold all execution with a zero limit so the job stays queued.
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 0},
                       ).status_code == 200
    submit(mp, "post-rollback", "abc")
    assert job(mp, "post-rollback")["status"] == "waiting"

    assert mp.http.post("/rollback", json={"version": "v1"}).status_code == 200
    v1 = [i for i in mp.http.get("/instances").json() if i["version"] == "v1"]
    active_id = mp.http.get("/status").json()["active_instance_id"]
    mp.http.put("/quota/global", json={"limit": 1})
    wait_job(mp, "post-rollback", lambda j: j["status"] == "succeeded")
    done = job(mp, "post-rollback")
    assert done["result"] == "v1:ABC" and done["result_version"] == "v1"
    assert done["attempts"][0]["instance_id"] == active_id


# -----------------------------------------------------------------------
# quota: jobs and ordinary requests share the same two-level pool
# -----------------------------------------------------------------------
def test_job_and_tcp_request_compete_for_one_slot(manager):
    """With one global slot, one of the two kinds waits and the other runs."""
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 1}
                       ).status_code == 200
    r = submit(mp, "first-job", "slow:job")
    assert r.status_code == 201
    wait_until(lambda: job(mp, "first-job")["status"] == "taken",
               label="job took the only slot")

    c = BizClient(mp.front_port, timeout=30)
    c.send_raw({"id": "tcp-behind", "content": "quick"})
    wait_until(lambda: "tcp-behind" in waiting_ids(mp),
               label="tcp request waits behind the job")
    # The job's slot is visible in the shared total.
    assert quota(mp)["global"]["in_use"] == 1
    # Once the job's real work finishes, its slot is returned and the TCP
    # request is granted to its own connection.
    wait_job(mp, "first-job", lambda j: j["status"] == "succeeded", timeout=20)
    assert c.read_line(timeout=15)["id"] == "tcp-behind"
    wait_until(lambda: quota(mp)["global"]["in_use"] == 0, label="slot free")
    c.close()


def test_tcp_request_holding_slot_makes_job_wait_in_arrival_order(manager):
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 1}
                       ).status_code == 200
    c = BizClient(mp.front_port, timeout=30)
    c.send_raw({"id": "tcp-first", "content": "slow:hold"})
    wait_until(lambda: "tcp-first" in executing_ids(mp), label="tcp holds slot")
    submit(mp, "job-behind", "x")
    wait_until(lambda: job(mp, "job-behind")["status"] == "waiting",
               label="job queued behind tcp")
    assert job(mp, "job-behind")["attempts"] == []
    assert c.read_line(timeout=15)["id"] == "tcp-first"
    wait_job(mp, "job-behind", lambda j: j["status"] == "succeeded")
    assert quota(mp)["global"]["in_use"] == 0
    c.close()


def test_full_group_does_not_block_other_work_and_unknown_group_rejected(manager):
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config", json={
        "groups": {"default": 1, "batch": 1}, "global_limit": 2,
    }).status_code == 200
    # An unknown group may not create a job at all.
    bad = submit(mp, "ghost-job", "x", group="ghost")
    assert bad.status_code == 400
    assert "ghost-job" not in job_ids(mp)

    # Fill 'default' with a long ordinary request, keep the job queued.
    c = BizClient(mp.front_port, timeout=30)
    c.send_raw({"id": "hold-default", "content": "slow:h"})
    wait_until(lambda: "hold-default" in executing_ids(mp), label="default full")
    submit(mp, "default-job", "x")
    wait_until(lambda: job(mp, "default-job")["status"] == "waiting",
               label="job waits on full default group")
    # A job in a different group uses the other group slot meanwhile.
    ok = submit(mp, "batch-job", "y", group="batch")
    assert ok.status_code == 201
    wait_job(mp, "batch-job", lambda j: j["status"] == "succeeded",
             label="batch job runs while default is full")
    assert job(mp, "default-job")["status"] == "waiting"
    assert c.read_line(timeout=15)["id"] == "hold-default"
    wait_job(mp, "default-job", lambda j: j["status"] == "succeeded")
    c.close()


def test_group_with_pending_job_cannot_be_removed(manager):
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config", json={
        "groups": {"default": 1, "batch": 1}, "global_limit": 1,
    }).status_code == 200
    # Fill the only global slot with a default request, then queue a job
    # under 'batch' (which is legal: it simply waits).
    c = BizClient(mp.front_port, timeout=30)
    c.send_raw({"id": "occupy", "content": "slow:o"})
    wait_until(lambda: "occupy" in executing_ids(mp), label="slot taken")
    submit(mp, "pending-batch", "x", group="batch")
    wait_until(lambda: job(mp, "pending-batch")["status"] == "waiting",
               label="batch job pending")
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": 1}, "global_limit": 1})
    assert r.status_code == 409
    c.read_line(timeout=15)
    wait_job(mp, "pending-batch", lambda j: j["status"] == "succeeded")
    # With nothing pending the group is removable again.
    r = mp.http.put("/quota/config",
                    json={"groups": {"default": 1}, "global_limit": 1})
    assert r.status_code == 200
    c.close()


def test_jobs_still_run_without_quota(manager):
    mp = manager
    activate(mp, "v1")
    assert quota(mp)["enabled"] is False
    submit(mp, "no-quota-job", "free")
    wait_job(mp, "no-quota-job", lambda j: j["status"] == "succeeded")
    assert job(mp, "no-quota-job")["result"] == "v1:FREE"


# -----------------------------------------------------------------------
# draining: a job-only old process still holds drain open
# -----------------------------------------------------------------------
def test_drain_waits_for_taken_job_of_old_version_with_no_tcp_connection(manager):
    """The old process owns a taken attempt and no client connection at all.

    Draining must wait for that attempt to finish before the process exits;
    the result is still stored under the old version.
    """
    mp = manager
    activate(mp, "v1")
    # Let the job be taken by v1 but keep it running long enough to switch.
    r = submit(mp, "drain-job", "slow:long")
    assert r.status_code == 201
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    wait_until(lambda: job(mp, "drain-job")["status"] == "taken",
               label="v1 took the attempt")
    assert job(mp, "drain-job")["instance_id"] == v1["id"]
    # The v1 process genuinely holds no business connection.
    assert mp.http.get("/connections", params={"instance_id": v1["id"]}).json() == []

    publish_and_probe(mp, "v2", required=1)
    pub = mp.http.get("/publishes").json()[-1]
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 200

    def v1_state():
        return next(i for i in mp.http.get("/instances").json() if i["id"] == v1["id"])

    # v1 is draining; it must stay alive until its attempt's result is done.
    wait_until(lambda: v1_state()["state"] == "draining", label="v1 draining")
    assert v1_state()["live"] is True
    assert job(mp, "drain-job")["status"] == "taken"
    wait_job(mp, "drain-job", lambda j: j["status"] == "succeeded", timeout=20)
    done = job(mp, "drain-job")
    assert done["result_version"] == "v1"
    assert done["attempts"][0]["instance_id"] == v1["id"]
    # Only now may the real connection/job count reach zero and v1 exit.
    wait_until(lambda: v1_state()["state"] == "exited", timeout=15, label="v1 exits")
    # A job submitted after the switch goes to v2.
    submit(mp, "after-switch", "y")
    wait_job(mp, "after-switch", lambda j: j["status"] == "succeeded")
    assert job(mp, "after-switch")["result_version"] == "v2"


def test_trial_instance_never_takes_background_jobs(manager):
    mp = manager
    activate(mp, "v1")
    pub = mp.http.post("/publish", json={"version": "v2", "required": 3}).json()
    trial = mp.http.get(f"/instances/{pub['trial_id']}").json()
    assert trial["role"] == "trial"
    submit(mp, "not-trial", "x")
    wait_job(mp, "not-trial", lambda j: j["status"] == "succeeded")
    assert job(mp, "not-trial")["attempts"][0]["instance_id"] != trial["id"]


def test_no_accepting_instance_does_not_block_ordinary_requests(manager):
    """A job stuck for lack of an accepting instance must not hold up TCP work.

    The active version is killed, so new connections are refused and jobs
    cannot be taken; an older, still-pinned connection keeps sending
    ordinary requests, which continue to be granted and executed by its
    own (draining) process.
    """
    mp = manager
    activate(mp, "v1")
    old = BizClient(mp.front_port, timeout=30)  # pinned to v1 while v1 accepts
    publish_and_probe(mp, "v2", required=1)
    pub = mp.http.get("/publishes").json()[-1]
    assert mp.http.post(f"/publish/{pub['id']}/switch").status_code == 200
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 2}, "global_limit": 2}
                       ).status_code == 200
    v2 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v2")
    os.kill(v2["pid"], signal.SIGKILL)
    wait_until(lambda: next(
        i for i in mp.http.get("/instances").json() if i["id"] == v2["id"]
    )["state"] == "crashed", label="active v2 crashed")

    submit(mp, "orphan-job", "x")
    wait_until(lambda: job(mp, "orphan-job")["status"] == "waiting",
               label="job waits for an accepting instance")
    # An ordinary request on the old pinned connection still progresses.
    old.send_raw({"id": "old-tcp", "content": "still works"})
    reply = old.read_line(timeout=15)
    assert reply["id"] == "old-tcp" and reply["version"] == "v1"
    assert job(mp, "orphan-job")["status"] == "waiting"
    old.close()


def test_job_endpoints_do_not_touch_ordinary_request_endpoints(manager):
    mp = manager
    activate(mp, "v1")
    submit(mp, "iso-job", "x")
    wait_job(mp, "iso-job", lambda j: j["status"] == "succeeded")
    # Ordinary-request query/cancel/ACK APIs never see the job.
    assert all(r["id"] != "iso-job" for r in mp.http.get("/requests").json())
    assert mp.http.post("/quota/requests/iso-job/cancel").status_code == 404
    # Jobs cannot be addressed by the ordinary job-less short paths either.
    assert mp.http.get("/jobs/no-such-job").status_code == 404


# -----------------------------------------------------------------------
# worker death: one automatic retry, then a terminated result
# -----------------------------------------------------------------------
def test_first_attempt_death_requeues_job_to_tail_then_retries(manager):
    mp = manager
    activate(mp, "v1")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "retry-job", "slow:x")
    wait_until(lambda: job(mp, "retry-job")["status"] == "taken",
               label="v1 took attempt 1")
    assert job(mp, "retry-job")["attempt_no"] == 1
    # Kill the exact incarnation while attempt 1 is running.
    os.kill(v1["pid"], signal.SIGKILL)
    wait_until(lambda: next(
        i for i in mp.http.get("/instances").json() if i["id"] == v1["id"]
    )["state"] == "crashed", label="v1 crashed")
    row = job(mp, "retry-job")
    # Attempt 1 died before its result was durable: back to the tail.
    assert row["status"] == "waiting" and row["attempt_no"] == 1
    assert row["attempts"][0]["state"] == "dead"
    assert "died" in row["attempts"][0]["reason"]

    # A new accepting instance is needed for the takeover: activate again
    # (the crashed incarnation is no longer active).
    activate(mp, "v1")
    wait_job(mp, "retry-job", lambda j: j["status"] == "succeeded", timeout=20)
    done = job(mp, "retry-job")
    assert done["attempt_no"] == 2
    assert [a["attempt_no"] for a in done["attempts"]] == [1, 2]
    assert done["attempts"][0]["state"] == "dead"
    assert done["attempts"][1]["state"] == "succeeded"
    # The second attempt was taken by the *new* accepting instance.
    new_active = mp.http.get("/status").json()["active_instance_id"]
    assert done["attempts"][1]["instance_id"] == new_active


def test_second_attempt_death_terminates_job_with_reason(manager):
    mp = manager
    activate(mp, "v1")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "doomed-job", "slow:x")
    wait_until(lambda: job(mp, "doomed-job")["status"] == "taken",
               label="attempt 1 taken")
    os.kill(v1["pid"], signal.SIGKILL)
    wait_until(lambda: job(mp, "doomed-job")["status"] == "waiting",
               label="requeued after attempt 1 death")
    # A *new* v1 instance is needed for attempt 2.
    activate(mp, "v1")
    new_active = mp.http.get("/status").json()["active_instance_id"]
    wait_until(lambda: job(mp, "doomed-job")["attempt_no"] == 2
               and job(mp, "doomed-job")["status"] == "taken",
               label="attempt 2 taken by the new instance")
    assert job(mp, "doomed-job")["instance_id"] == new_active
    # Kill the second incarnation too.
    inst = mp.http.get(f"/instances/{new_active}").json()
    os.kill(inst["pid"], signal.SIGKILL)
    wait_job(mp, "doomed-job", lambda j: j["status"] == "terminated",
             label="terminated after attempt 2 death")
    done = job(mp, "doomed-job")
    assert done["result"] is None
    assert done["terminated_reason"]
    assert [a["state"] for a in done["attempts"]] == ["dead", "dead"]
    # At most two attempts ever: no third takeover.
    time.sleep(0.8)
    assert job(mp, "doomed-job")["attempt_no"] == 2
    assert len(job(mp, "doomed-job")["attempts"]) == 2


def test_durable_result_survives_worker_death_after_completion(manager):
    """A stored success is not rewritten when the process dies afterwards."""
    mp = manager
    activate(mp, "v1")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "stable-job", "keep me")
    wait_job(mp, "stable-job", lambda j: j["status"] == "succeeded")
    before = job(mp, "stable-job")
    os.kill(v1["pid"], signal.SIGKILL)
    time.sleep(1.0)
    after = job(mp, "stable-job")
    assert after["status"] == "succeeded"
    assert after["result"] == before["result"] == "v1:KEEP ME"
    assert after["attempts"] == before["attempts"]


def test_duplicate_report_cannot_rewrite_a_durable_result(manager):
    """A resent (lost reply) or stale attempt report never changes a result.

    The worker's real channel is the manager's RPC socket; here we speak it
    directly as the same live instance to replay an already-applied report
    and to report an expired attempt number.
    """
    from common import recv_msg, send_msg

    mp = manager
    activate(mp, "v1")
    submit(mp, "locked-job", "original")
    wait_job(mp, "locked-job", lambda j: j["status"] == "succeeded")
    before = job(mp, "locked-job")
    assert before["result"] == "v1:ORIGINAL"
    inst = mp.http.get(f"/instances/{before['instance_id']}").json()

    rpc = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    rpc.connect(str(mp.state_dir / "manager-rpc.sock"))
    send_msg(rpc, {
        "op": "hello", "instance_id": inst["id"], "token": inst["token"],
        "version": inst["version"], "role": inst["role"],
        "pid": inst["pid"], "start_time": inst["start_time"],
    })
    assert recv_msg(rpc)["ok"] is True
    # Exact same attempt, as if the original reply had been lost and the
    # worker retried the report: the manager has it, nothing changes.
    send_msg(rpc, {"seq": 1, "op": "job_result", "job_id": "locked-job",
                   "attempt_no": 1, "result": "v1:OVERWRITTEN"})
    reply = recv_msg(rpc)
    assert reply["ok"] is True and reply["applied"] is False
    # An expired attempt number is likewise ignored.
    send_msg(rpc, {"seq": 2, "op": "job_result", "job_id": "locked-job",
                   "attempt_no": 0, "result": "v1:EXPIRED"})
    reply = recv_msg(rpc)
    assert reply["ok"] is True and reply["applied"] is False
    rpc.close()

    after = job(mp, "locked-job")
    assert after["result"] == "v1:ORIGINAL"
    assert after["result_version"] == "v1"
    assert after["completed_at"] == before["completed_at"]
    assert len(after["attempts"]) == 1


def test_requeued_attempt_goes_to_tail_and_returns_its_slot(manager):
    """Attempt 1 death frees the slot and puts the job behind later arrivals."""
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 1}
                       ).status_code == 200
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "tail-a", "slow:a")
    wait_until(lambda: job(mp, "tail-a")["status"] == "taken", label="A taken")
    assert quota(mp)["global"]["in_use"] == 1
    submit(mp, "tail-b", "b")
    wait_until(lambda: job(mp, "tail-b")["status"] == "waiting", label="B queued")

    os.kill(v1["pid"], signal.SIGKILL)
    # The dead attempt's slot is returned and A moves behind B.
    wait_until(lambda: job(mp, "tail-a")["status"] == "waiting"
               and quota(mp)["global"]["in_use"] == 0,
               label="A requeued, slot returned")
    activate(mp, "v1")
    wait_until(lambda: job(mp, "tail-b")["status"] == "succeeded"
               and job(mp, "tail-a")["status"] == "succeeded",
               timeout=20, label="both jobs finish")
    b_attempt = job(mp, "tail-b")["attempts"][0]
    a_attempts = job(mp, "tail-a")["attempts"]
    assert len(a_attempts) == 2
    # B was enqueued before A's requeue, so B was taken first.
    assert b_attempt["taken_at"] <= a_attempts[1]["taken_at"]


def test_temporarily_unreachable_worker_keeps_its_attempt_and_slot(manager):
    """A live-but-silent process is not dead: no requeue, no slot return."""
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 1}
                       ).status_code == 200
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "silent-worker", "slow:x")
    wait_until(lambda: job(mp, "silent-worker")["status"] == "taken",
               label="attempt taken")
    os.kill(v1["pid"], signal.SIGSTOP)
    try:
        # Several liveness sweeps miss their pong, but the pid identity is
        # still alive; nothing may be requeued and the slot stays held.
        time.sleep(3.0)
        row = job(mp, "silent-worker")
        assert row["status"] == "taken" and row["attempt_no"] == 1
        assert row["attempts"][0]["state"] == "taken"
        assert quota(mp)["global"]["in_use"] == 1
        assert next(i for i in mp.http.get("/instances").json()
                    if i["id"] == v1["id"])["state"] == "running"
    finally:
        os.kill(v1["pid"], signal.SIGCONT)
    wait_job(mp, "silent-worker", lambda j: j["status"] == "succeeded",
             timeout=20, label="result after process resumes")
    done = job(mp, "silent-worker")
    assert len(done["attempts"]) == 1  # executed exactly once
    assert quota(mp)["global"]["in_use"] == 0


# -----------------------------------------------------------------------
# manager restart: taken attempts and slots survive
# -----------------------------------------------------------------------
def test_manager_restart_keeps_taken_attempt_and_returns_its_result(manager):
    mp = manager
    activate(mp, "v1")
    assert mp.http.put("/quota/config",
                       json={"groups": {"default": 1}, "global_limit": 1}
                       ).status_code == 200
    submit(mp, "survivor", "slow:job")
    wait_until(lambda: job(mp, "survivor")["status"] == "taken",
               label="attempt taken before restart")
    before = job(mp, "survivor")
    assert quota(mp)["global"]["in_use"] == 1

    fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
    mp.stop()
    mp2 = start_manager(sd, front_port=fp, http_port=hp)
    try:
        # Nothing was returned by the restart: the attempt and its slot
        # are still held by the surviving process; it was not requeued.
        during = job(mp2, "survivor")
        assert during["status"] == "taken"
        assert during["attempt_no"] == 1
        assert during["instance_id"] == before["instance_id"]
        assert quota(mp2)["global"]["in_use"] == 1
        # The surviving process reports the computed result after recovery.
        wait_job(mp2, "survivor", lambda j: j["status"] == "succeeded",
                 timeout=20, label="result after manager restart")
        assert job(mp2, "survivor")["result_version"] == "v1"
        assert quota(mp2)["global"]["in_use"] == 0
        assert len(job(mp2, "survivor")["attempts"]) == 1
    finally:
        mp2.stop()


def test_manager_restart_requeues_attempt_of_process_dead_while_down(manager):
    """A process found dead during recovery follows the worker-death rule."""
    mp = manager
    activate(mp, "v1")
    v1 = next(i for i in mp.http.get("/instances").json() if i["version"] == "v1")
    submit(mp, "down-job", "slow:x")
    wait_until(lambda: job(mp, "down-job")["status"] == "taken",
               label="attempt taken")
    fp, hp, sd = mp.front_port, mp.http_port, mp.state_dir
    mp.stop()
    kill_verified(v1["pid"], v1["start_time"])
    mp2 = start_manager(sd, front_port=fp, http_port=hp)
    try:
        wait_until(lambda: job(mp2, "down-job")["status"] in (
            "waiting", "terminated"
        ), label="dead attempt resolved during recovery")
        row = job(mp2, "down-job")
        # Attempt 1 died: one retry is allowed, so it waits at the tail.
        assert row["status"] == "waiting" and row["attempt_no"] == 1
        assert row["attempts"][0]["state"] == "dead"
        assert quota(mp2)["global"]["in_use"] == 0
    finally:
        mp2.stop()
