"""Local process-management service.

Responsibilities
----------------
* Owns the single public TCP service port and accepts every business
  connection itself, then hands the accepted file descriptor to the
  worker process that currently owns new connections (SCM_RIGHTS).  The
  mapping is decided once at accept time and never changes, so a
  connection and every reply on it stay pinned to one worker/version.
* Persists all management state in SQLite *before* the corresponding
  action: request registration precedes processing; an ACK counts only
  once it is durable; completion and socket writes never imply an ACK.
* Drives the publish -> probe -> switch/cancel state machine, rollback,
  test pause/release, crash bookkeeping and restart recovery.

The service only ever starts worker programs shipped inside this project
and only binds loopback/local addresses.
"""
from __future__ import annotations

import argparse
import errno
import json
import os
import secrets
import signal
import socket
import struct
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, StrictInt

from common import proc_start_time, recv_msg, send_msg
from db import DB, now
from presets import PRESETS, get_preset

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
WORKER_SCRIPT = os.path.join(PROJECT_DIR, "worker.py")


# -----------------------------------------------------------------------
# data models
# -----------------------------------------------------------------------
class ActivateBody(BaseModel):
    version: str


class PublishBody(BaseModel):
    version: str
    required: Optional[int] = None


class RollbackBody(BaseModel):
    version: str


class PauseBody(BaseModel):
    note: Optional[str] = None


# StrictInt (not int) so booleans are rejected: limits are non-negative
# *integers*, and ``true`` must not silently mean 1.
class QuotaConfigBody(BaseModel):
    groups: dict[str, StrictInt]
    global_limit: StrictInt


class GroupLimitBody(BaseModel):
    limit: StrictInt


@dataclass
class WorkerHandle:
    instance_id: str
    version: str
    role: str
    control_path: str
    token: str
    pid: Optional[int]
    start_time: Optional[float]
    popen: Optional[object]
    last_pong: dict = field(default_factory=dict)
    alive: bool = True
    fail_streak: int = 0


# -----------------------------------------------------------------------
# core service
# -----------------------------------------------------------------------
class ManagerService:
    def __init__(self, state_dir: str, host: str, port: int, required_probes: int):
        self.state_dir = os.path.abspath(state_dir)
        os.makedirs(self.state_dir, exist_ok=True)
        os.chmod(self.state_dir, 0o700)
        self.host = host
        self.port = port
        self.default_required = required_probes

        self.db = DB(os.path.join(self.state_dir, "manager.sqlite3"))
        self.rpc_path = os.path.join(self.state_dir, "manager-rpc.sock")
        self.http_info_path = os.path.join(self.state_dir, "http.json")

        self._handles: dict[str, WorkerHandle] = {}
        self._handles_lock = threading.RLock()
        # Instances intentionally being shut down (cancel/teardown).  Their
        # exit must never be reported as a crash, even when the liveness
        # loop notices the dead pid before the terminating call finishes.
        self._terminating: set[str] = set()
        self._op_lock = threading.RLock()
        self._stop = threading.Event()
        self._ready = threading.Event()

        self.front_sock: Optional[socket.socket] = None
        self.rpc_sock: Optional[socket.socket] = None
        self.uvicorn_server: Optional[uvicorn.Server] = None
        self.http_port: Optional[int] = None

        self._hello_tokens: dict[str, str] = {}

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        self._start_rpc_server()
        self._recover()
        # After recovery, requests that were waiting when the manager went
        # down keep their durable order; hand out any slots that are free
        # right now.  Surviving processes keep the grants they already
        # hold (quota_state='granted' is untouched by recovery).
        try:
            self._grant_and_notify()
        except Exception as exc:
            self._log(f"startup quota sweep failed: {exc!r}")
        self._start_front_listener()
        threading.Thread(target=self._front_accept_loop, name="front-accept", daemon=True).start()
        threading.Thread(target=self._liveness_loop, name="liveness", daemon=True).start()
        threading.Thread(target=self._quota_sweep_loop, name="quota-sweep", daemon=True).start()
        self._ready.set()

    def stop(self, *_: object) -> None:
        if self._stop.is_set():
            return
        self._stop.set()
        self._ready.clear()
        for s in (self.front_sock, self.rpc_sock):
            try:
                if s is not None:
                    s.close()
            except OSError:
                pass
        if self.uvicorn_server is not None:
            self.uvicorn_server.should_exit = True
        time.sleep(0.1)
        try:
            self.db.close()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # RPC server (worker -> manager), length-prefixed JSON over AF_UNIX
    # ------------------------------------------------------------------
    def _start_rpc_server(self) -> None:
        try:
            os.unlink(self.rpc_path)
        except FileNotFoundError:
            pass
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.bind(self.rpc_path)
        os.chmod(self.rpc_path, 0o600)
        s.listen(32)
        self.rpc_sock = s
        threading.Thread(target=self._rpc_accept_loop, name="rpc-accept", daemon=True).start()

    def _rpc_accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self.rpc_sock.accept()
            except OSError:
                return
            threading.Thread(target=self._rpc_conn, args=(conn,), name="rpc-conn", daemon=True).start()

    def _rpc_conn(self, conn: socket.socket) -> None:
        instance_id: Optional[str] = None
        send_lock = threading.Lock()
        try:
            while True:
                msg = recv_msg(conn)
                if msg is None:
                    return
                if instance_id is None:
                    if msg.get("op") != "hello":
                        send_msg(conn, {"ok": False, "error": "first message must be hello"})
                        return
                    instance_id = self._authenticate_hello(msg, conn, send_lock)
                    if instance_id is None:
                        return
                    continue
                reply = self._dispatch_rpc(instance_id, msg)
                with send_lock:
                    send_msg(conn, {"seq": msg.get("seq"), **reply})
        except (OSError, ConnectionError, ValueError) as exc:
            self._log(f"rpc conn error ({instance_id}): {exc}")
        finally:
            conn.close()

    def _authenticate_hello(self, msg: dict, conn: socket.socket, send_lock: threading.Lock):
        instance_id = msg.get("instance_id")
        token = msg.get("token")
        row = self.db.get_instance(instance_id) if instance_id else None
        if row is None or row["token"] != token:
            with send_lock:
                send_msg(conn, {"ok": False, "error": "unknown instance or bad token"})
            return None
        # Identity must match the durable record: same pid incarnation.
        if row["pid"] and msg.get("pid") != row["pid"]:
            with send_lock:
                send_msg(conn, {"ok": False, "error": "pid mismatch"})
            return None
        if row["start_time"] is not None and msg.get("start_time") != row["start_time"]:
            with send_lock:
                send_msg(conn, {"ok": False, "error": "start_time mismatch"})
            return None
        with self._handles_lock:
            handle = self._handles.get(instance_id)
            if handle is not None:
                handle.alive = True
                handle.fail_streak = 0
                handle.pid = row["pid"]
                handle.start_time = row["start_time"]
        with send_lock:
            send_msg(conn, {"ok": True, "op": "hello_ack"})
        self._log(f"worker hello accepted: {instance_id} version={row['version']}")
        return instance_id

    def _dispatch_rpc(self, instance_id: str, msg: dict) -> dict:
        op = msg.get("op")
        try:
            if op == "register_request":
                return self._rpc_register(instance_id, msg)
            if op == "request_completed":
                return self._rpc_completed(instance_id, msg)
            if op == "ack":
                return self._rpc_ack(msg)
            if op == "quota_before_exec":
                return self._rpc_before_exec(instance_id, msg)
            if op == "quota_wait":
                return self._rpc_quota_poll(instance_id, msg)
            if op == "conn_closed":
                return self._rpc_conn_closed(instance_id, msg)
            if op == "ping":
                return {"ok": True, "op": "pong"}
            return {"ok": False, "error": f"unknown op {op!r}"}
        except Exception as exc:  # never let the rpc thread die on bad input
            return {"ok": False, "error": str(exc)}

    def _rpc_register(self, instance_id: str, msg: dict) -> dict:
        request_id = str(msg["request_id"])
        conn_id = str(msg["conn_id"])
        content = str(msg["content"])
        probe = bool(msg.get("probe"))
        raw_group = msg.get("group")
        row = self.db.get_request(request_id)
        if row is not None:
            # Idempotent retry after an RPC reset: same request, same owner.
            if row["conn_id"] != conn_id or row["instance_id"] != instance_id:
                return {"ok": False, "error": "request id already used by another connection"}
            cfg = self.db.get_quota_config()
            return {
                "ok": True,
                "held": bool(row["paused"]),
                "quota": {
                    "active": bool(cfg.get("enabled")) and not row["is_probe"],
                    "group": row["group_name"],
                    "state": row["quota_state"],
                },
            }

        inst = self.db.get_instance(instance_id)
        state = {"held": False, "rejected": None, "state": None,
                 "group": "default", "enabled": False}
        grants: list[tuple[str, str]] = []

        def _write(c):
            cfg = self._cfg_in_tx(c)
            enabled = bool(cfg.get("enabled"))
            group_name = raw_group if isinstance(raw_group, str) and raw_group else "default"
            if enabled and not probe:
                # Business requests on a quota-enabled deployment must name
                # a configured group (omission means "default"); anything
                # else is an explicit error and creates no request row.
                if group_name not in (cfg.get("groups") or {}):
                    state["rejected"] = group_name
                    return
            quota_state = "waiting" if (enabled and not probe) else None
            state["enabled"] = enabled and not probe
            state["group"] = group_name
            c.execute(
                "INSERT INTO connections(id,instance_id,version,accepted_at,state) "
                "VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                (conn_id, instance_id, inst["version"], now(), "open"),
            )
            hold = c.execute(
                "SELECT 1 FROM paused_requests WHERE request_id=? AND released_at IS NULL",
                (request_id,),
            ).fetchone()
            state["held"] = hold is not None
            c.execute(
                "INSERT INTO requests(id,conn_id,instance_id,version,content,"
                "registered_at,paused,group_name,is_probe,quota_state) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (request_id, conn_id, instance_id, inst["version"], content,
                 now(), 1 if state["held"] else 0, group_name,
                 1 if probe else 0, quota_state),
            )
            if quota_state == "waiting":
                grants.extend(self._grant_in_tx(c))
                state["state"] = c.execute(
                    "SELECT quota_state FROM requests WHERE id=?", (request_id,)
                ).fetchone()["quota_state"]
            else:
                state["state"] = quota_state

        self.db.tx(_write)
        if state["rejected"] is not None:
            # Not registered at all: a clear, non-durable rejection.
            return {"ok": True, "rejected": "unknown_group",
                    "group": state["rejected"]}
        self._notify_quota(granted=grants)
        return {
            "ok": True,
            "held": state["held"],
            "quota": {
                "active": state["enabled"],
                "group": state["group"],
                "state": state["state"],
            },
        }

    def _rpc_completed(self, instance_id: str, msg: dict) -> dict:
        request_id = str(msg["request_id"])
        probe = bool(msg.get("probe"))
        first_completion = {"value": False}
        grants: list[tuple[str, str]] = []

        def _write(c):
            row = c.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
            if row is None:
                raise RuntimeError("completion for unregistered request")
            if row["completed_at"] is None:
                c.execute("UPDATE requests SET completed_at=? WHERE id=?", (now(), request_id))
                if row["quota_state"] in ("granted", "waiting"):
                    # Business work is done: the execution slot is returned
                    # in the same transaction as the completion record.
                    c.execute(
                        "UPDATE requests SET quota_state='completed', quota_released_at=? "
                        "WHERE id=?",
                        (now(), request_id),
                    )
                first_completion["value"] = True
                if probe:
                    c.execute(
                        "UPDATE publishes SET probe_count=probe_count+1 "
                        "WHERE trial_id=? AND state='probing'",
                        (instance_id,),
                    )
                grants.extend(self._grant_in_tx(c))

        self.db.tx(_write)
        self._notify_quota(granted=grants)
        return {"ok": True, "first": first_completion["value"]}

    def _rpc_before_exec(self, instance_id: str, msg: dict) -> dict:
        """Final checkpoint after a grant and before business work starts.

        This is where the test pause point lives for quota-enabled
        requests: the request is durably in the ``granted`` state and has
        not performed any work yet.
        """
        request_id = str(msg["request_id"])
        row = self.db.get_request(request_id)
        if row is None or row["instance_id"] != instance_id:
            return {"ok": False, "error": "unknown request for this instance"}
        if row["terminated_at"] is not None:
            return {"ok": False, "error": "request terminated (worker died)"}
        if row["cancelled_at"] is not None:
            return {"ok": True, "go": False, "paused": False, "cancelled": True}
        if row["quota_state"] != "granted":
            return {"ok": True, "go": False, "paused": False,
                    "cancelled": False, "waiting": True}
        hold = self.db.one(
            "SELECT 1 FROM paused_requests WHERE request_id=? AND released_at IS NULL",
            (request_id,),
        )
        return {"ok": True, "go": hold is None, "paused": hold is not None,
                "cancelled": False}

    def _rpc_quota_poll(self, instance_id: str, msg: dict) -> dict:
        """Read a request's current quota/pause state (used for waiting).

        Workers poll this while a request is queued.  It is a pure read:
        grants themselves are decided by the write transactions that
        release slots or change limits, never by a poll.
        """
        request_id = str(msg["request_id"])
        row = self.db.get_request(request_id)
        if row is None or row["instance_id"] != instance_id:
            return {"ok": False, "error": "unknown request for this instance"}
        hold = self.db.one(
            "SELECT 1 FROM paused_requests WHERE request_id=? AND released_at IS NULL",
            (request_id,),
        )
        return {
            "ok": True,
            "quota_state": row["quota_state"],
            "cancelled": row["cancelled_at"] is not None,
            "terminated": row["terminated_at"] is not None,
            "completed": row["completed_at"] is not None,
            "paused": hold is not None,
        }

    def _rpc_ack(self, msg: dict) -> dict:
        request_id = str(msg["request_id"])
        result = {"existed": False, "duplicate": False, "acked": False}

        def _write(c):
            row = c.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
            if row is None:
                return
            result["existed"] = True
            if row["acked"]:
                result["duplicate"] = True
                result["acked"] = True
                return
            c.execute(
                "UPDATE requests SET acked=1, acked_at=? WHERE id=?",
                (now(), request_id),
            )
            result["acked"] = True

        self.db.tx(_write)
        return {"ok": True, **result}

    def _rpc_conn_closed(self, instance_id: str, msg: dict) -> dict:
        conn_id = str(msg["conn_id"])
        self.db.execute(
            "UPDATE connections SET state='closed', closed_at=? "
            "WHERE id=? AND state='open'",
            (now(), conn_id),
        )
        return {"ok": True}

    # ------------------------------------------------------------------
    # shared execution quota
    # ------------------------------------------------------------------
    # The quota is a single durable pool in SQLite shared by every work
    # version and every worker process.  A *grant* is the transaction that
    # flips a request's quota_state from 'waiting' to 'granted'; it is only
    # possible while both the global and the request's group are strictly
    # below their limits.  All granting happens inside a BEGIN IMMEDIATE
    # transaction, so two workers (or two manager threads, or a restart
    # racing a worker) can never over-grant.  Waiting requests are served
    # in durable registration order (registered_at, then id as a stable
    # tie-break).

    def _cfg_in_tx(self, c) -> dict:
        row = c.execute("SELECT value FROM meta WHERE key='quota'").fetchone()
        if row is None:
            return {"enabled": False, "groups": {}}
        cfg = json.loads(row["value"])
        cfg.setdefault("enabled", False)
        cfg.setdefault("groups", {})
        return cfg

    @staticmethod
    def _usage_in_tx(c) -> tuple[int, dict[str, int]]:
        total = c.execute(
            "SELECT COUNT(*) n FROM requests WHERE quota_state='granted'"
        ).fetchone()["n"]
        rows = c.execute(
            "SELECT group_name, COUNT(*) n FROM requests "
            "WHERE quota_state='granted' GROUP BY group_name"
        ).fetchall()
        return total, {r["group_name"]: r["n"] for r in rows}

    def _grant_in_tx(self, c) -> list[tuple[str, str]]:
        """Grant as many waiting requests as the two levels allow.

        Returns ``[(instance_id, request_id), ...]`` for the requests that
        were granted by *this* call, so the manager can wake their owning
        worker processes.  Must only be called inside a write transaction.

        Selection order is durable registration order; a request is
        skipped when its own group is full (another group may still make
        progress) and no grant is possible once the global limit is used
        up.  A lowered limit therefore simply stops new grants until the
        usage drops below it; already-granted requests keep their slots.
        """
        cfg = self._cfg_in_tx(c)
        if not cfg.get("enabled"):
            return []
        groups = cfg.get("groups") or {}
        global_limit = int(cfg.get("global_limit", 0))
        total, per_group = self._usage_in_tx(c)
        waiting = c.execute(
            "SELECT id, instance_id, group_name FROM requests "
            "WHERE quota_state='waiting' ORDER BY registered_at, id"
        ).fetchall()
        granted: list[tuple[str, str]] = []
        for row in waiting:
            group = row["group_name"]
            if group not in groups:
                continue  # an unconfigured group can never be granted
            if total >= global_limit:
                break  # global pool exhausted: nothing more is eligible
            if per_group.get(group, 0) >= groups[group]["limit"]:
                continue  # this group is full, but later groups may not be
            c.execute(
                "UPDATE requests SET quota_state='granted', quota_granted_at=? "
                "WHERE id=? AND quota_state='waiting'",
                (now(), row["id"]),
            )
            total += 1
            per_group[group] = per_group.get(group, 0) + 1
            granted.append((row["instance_id"], row["id"]))
        return granted

    @staticmethod
    def _terminate_requests_in_tx(c, instance_id: str, reason: str) -> None:
        """Mark an instance's waiting/executing requests as terminated.

        Ownership (instance_id, version, connection) is deliberately kept
        so the requests stay queryable and remain owned by the dead
        process; nobody will replay them.
        """
        c.execute(
            "UPDATE requests SET quota_state='dead', terminated_at=?, "
            "terminated_reason=? WHERE instance_id=? "
            "AND quota_state IN ('waiting','granted')",
            (now(), reason, instance_id),
        )

    def _grant_and_notify(self) -> list[tuple[str, str]]:
        grants: list[tuple[str, str]] = []

        def _write(c):
            grants.extend(self._grant_in_tx(c))

        self.db.tx(_write)
        self._notify_quota(granted=grants)
        return grants

    def _quota_sweep_loop(self) -> None:
        """Periodic safety net: re-evaluate waiting requests.

        Normal progress is event-driven (registration, completion, limit
        change, worker death), all of which call ``_grant_in_tx`` inside
        their own transaction.  This sweep only exists so a lost wake
        hint -- e.g. a control message that raced a crash -- cannot strand
        a queued request; it re-runs the same transactional grant rule.
        """
        while not self._stop.is_set():
            time.sleep(0.25)
            if self._stop.is_set():
                return
            try:
                if self.db.one(
                    "SELECT 1 FROM requests WHERE quota_state='waiting' LIMIT 1"
                ) is not None:
                    self._grant_and_notify()
            except Exception as exc:
                self._log(f"quota sweep error (continuing): {exc!r}")

    def _notify_quota(self, granted: list[tuple[str, str]],
                      cancelled: dict[str, str] | None = None) -> None:
        """Wake the worker processes that own newly granted/cancelled rows.

        Workers do not trust these messages as state: they are only a
        prompt to re-read durable state, so a message lost during a
        manager restart costs latency, never correctness.
        """
        by_instance: dict[str, dict[str, list[str]]] = {}
        for instance_id, request_id in granted:
            by_instance.setdefault(instance_id, {}).setdefault(
                "quota_granted", []
            ).append(request_id)
        for request_id, instance_id in (cancelled or {}).items():
            by_instance.setdefault(instance_id, {}).setdefault(
                "quota_cancelled", []
            ).append(request_id)
        for instance_id, ops in by_instance.items():
            handle = self._handles.get(instance_id)
            if handle is None:
                continue
            for op, request_ids in ops.items():
                self._send_control(handle, {"op": op, "request_ids": request_ids})

    # -- quota administration -------------------------------------------
    @staticmethod
    def _validate_limit(value: object, label: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise HTTPException(400, f"{label} must be an integer")
        if value < 0:
            raise HTTPException(400, f"{label} must be >= 0")
        return value

    def configure_quota(self, groups: dict[str, int],
                        global_limit: int) -> dict:
        """Enable the quota and (re)configure business groups.

        Must be called before the deployment starts accepting business
        traffic.  ``default`` is mandatory: any request that omits
        ``group`` lands there.  Groups may not be removed while requests
        are still waiting/executing under them.
        """
        if not isinstance(groups, dict):
            raise HTTPException(400, "groups must be an object")
        cleaned: dict[str, dict] = {}
        for name, limit in groups.items():
            if not isinstance(name, str) or not name:
                raise HTTPException(400, "group names must be non-empty strings")
            cleaned[name] = {"limit": self._validate_limit(limit, f"limit for {name!r}")}
        if "default" not in cleaned:
            raise HTTPException(400, "quota configuration must include the 'default' group")
        global_limit = self._validate_limit(global_limit, "global_limit")
        with self._op_lock:
            grants: list[tuple[str, str]] = []

            def _write(c):
                cfg = self._cfg_in_tx(c)
                for g in set(cfg.get("groups", {})) - set(cleaned):
                    pending = c.execute(
                        "SELECT COUNT(*) n FROM requests WHERE group_name=? "
                        "AND quota_state IN ('waiting','granted')",
                        (g,),
                    ).fetchone()["n"]
                    if pending:
                        raise HTTPException(
                            409,
                            f"cannot remove group {g!r}: {pending} request(s) still "
                            "waiting/executing",
                        )
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('quota',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps({"enabled": True, "global_limit": global_limit,
                                 "groups": cleaned}),),
                )
                grants.extend(self._grant_in_tx(c))

            self.db.tx(_write)
            self._notify_quota(granted=grants)
            self._log(f"quota enabled global={global_limit} groups={cleaned}")
            return self.db.quota_view()

    def set_quota_limit(self, group: str, limit: int) -> dict:
        limit = self._validate_limit(limit, "limit")
        with self._op_lock:
            grants: list[tuple[str, str]] = []

            def _write(c):
                cfg = self._cfg_in_tx(c)
                if not cfg.get("enabled"):
                    raise HTTPException(409, "quota is not enabled; configure it first")
                if group not in (cfg.get("groups") or {}):
                    raise HTTPException(404, f"unknown group {group!r}")
                cfg["groups"][group] = {"limit": limit}
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('quota',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(cfg),),
                )
                grants.extend(self._grant_in_tx(c))

            self.db.tx(_write)
            self._notify_quota(granted=grants)
            self._log(f"quota group {group} limit -> {limit}")
            return self.db.quota_view()

    def set_global_limit(self, limit: int) -> dict:
        limit = self._validate_limit(limit, "global_limit")
        with self._op_lock:
            grants: list[tuple[str, str]] = []

            def _write(c):
                cfg = self._cfg_in_tx(c)
                if not cfg.get("enabled"):
                    raise HTTPException(409, "quota is not enabled; configure it first")
                cfg["global_limit"] = limit
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('quota',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(cfg),),
                )
                grants.extend(self._grant_in_tx(c))

            self.db.tx(_write)
            self._notify_quota(granted=grants)
            self._log(f"quota global limit -> {limit}")
            return self.db.quota_view()

    def disable_quota(self) -> dict:
        with self._op_lock:
            grants: list[tuple[str, str]] = []

            def _write(c):
                cfg = self._cfg_in_tx(c)
                # With the quota gone, nothing may stay queued forever:
                # release every waiting request (limits no longer apply).
                rows = c.execute(
                    "SELECT id, instance_id FROM requests WHERE quota_state='waiting'"
                ).fetchall()
                for row in rows:
                    c.execute(
                        "UPDATE requests SET quota_state='granted', quota_granted_at=? "
                        "WHERE id=?",
                        (now(), row["id"]),
                    )
                    grants.append((row["instance_id"], row["id"]))
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('quota',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps({"enabled": False,
                                 "global_limit": cfg.get("global_limit", 0),
                                 "groups": cfg.get("groups", {})}),),
                )

            self.db.tx(_write)
            self._notify_quota(granted=grants)
            self._log("quota disabled; waiting requests released")
            return self.db.quota_view()

    def cancel_request(self, request_id: str) -> dict:
        """Admin cancel of a *waiting* request.

        Cancelling a still-waiting request is a durable tombstone: it can
        never be granted afterwards, and the owning worker reports the
        cancellation over the original TCP connection.  Cancelling a
        request that already holds a slot (granted) or has completed is
        explicitly too late -- the grant that actually happened wins.
        """
        outcome: dict = {}
        with self._op_lock:
            def _write(c):
                row = c.execute(
                    "SELECT * FROM requests WHERE id=?", (request_id,)
                ).fetchone()
                if row is None:
                    raise HTTPException(404, f"unknown request {request_id!r}")
                outcome["instance_id"] = row["instance_id"]
                outcome["group"] = row["group_name"]
                if row["cancelled_at"] is not None:
                    outcome.update(cancelled=True, reason="already_cancelled")
                    return
                if row["terminated_at"] is not None:
                    outcome.update(cancelled=False, reason="worker_died")
                    return
                if row["quota_state"] != "waiting" or row["completed_at"] is not None:
                    outcome.update(cancelled=False, reason="too_late")
                    return
                c.execute(
                    "UPDATE requests SET quota_state='cancelled', cancelled_at=?, "
                    "cancel_reason='admin_cancel' WHERE id=?",
                    (now(), request_id),
                )
                outcome.update(cancelled=True, reason="cancelled")

            self.db.tx(_write)
            if outcome.get("cancelled"):
                self._notify_quota(
                    granted=[],
                    cancelled={request_id: outcome["instance_id"]},
                )
            self._log(f"cancel {request_id}: {outcome.get('reason')}")
            return {"request_id": request_id, **outcome}

    def quota_status(self) -> dict:
        cfg = self.db.get_quota_config()
        groups = cfg.get("groups") or {}
        per_group = {
            name: self.db.group_usage(name, groups[name]["limit"])
            for name in sorted(groups)
        }
        return self.db.quota_view(per_group=per_group)

    # ------------------------------------------------------------------
    # front door: one listening socket, version chosen at accept() time
    # ------------------------------------------------------------------
    def _start_front_listener(self) -> None:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen(128)
        self.front_sock = s
        self.host, self.port = s.getsockname()
        self._log(f"front listener on {self.host}:{self.port}")

    def _front_accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                client, addr = self.front_sock.accept()
            except OSError as exc:
                if exc.errno in (errno.EBADF, errno.EINVAL):
                    return
                continue
            try:
                self._route_connection(client, addr)
            except Exception as exc:  # routing must never kill the loop
                self._log(f"route failure: {exc}")
                try:
                    client.close()
                except OSError:
                    pass

    def _route_connection(self, client: socket.socket, addr) -> None:
        if not self._ready.is_set():
            client.close()  # briefly reject while management is unavailable
            return
        active_id = self.db.get_meta("active_instance_id")
        handle = self._handles.get(active_id) if active_id else None
        if handle is None or not handle.alive or self._stop.is_set():
            # No live accepting version (e.g. crash before rollback).
            client.close()
            return
        conn_id = f"conn-{uuid.uuid4().hex[:12]}"
        self.db.insert_connection({
            "id": conn_id,
            "instance_id": handle.instance_id,
            "version": handle.version,
            "accepted_at": now(),
            "state": "open",
            "peer": f"{addr[0]}:{addr[1]}",
        })
        payload = {
            "op": "new_conn",
            "conn_id": conn_id,
            "peer": f"{addr[0]}:{addr[1]}",
            "version": handle.version,
        }
        try:
            self._pass_fd(handle.control_path, client.fileno(), payload, handle.token)
        except OSError as exc:
            self.db.execute(
                "UPDATE connections SET state='closed', closed_at=? WHERE id=?",
                (now(), conn_id),
            )
            raise RuntimeError(f"fd pass to {handle.instance_id} failed: {exc}")
        finally:
            # The descriptor now lives inside the worker; drop our reference.
            client.close()

    @staticmethod
    def _pass_fd(control_path: str, fd: int, payload: dict, token: str) -> None:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            s.connect(control_path)
            data = json.dumps({**payload, "token": token}, separators=(",", ":")).encode()
            # Header first, then the payload carrying the ancillary message,
            # so the worker's recv(4)/recvmsg() split stays aligned.
            s.sendall(struct.pack(">I", len(data)))
            s.sendmsg(
                [data],
                [(socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack("i", fd))],
            )
        finally:
            s.close()

    # ------------------------------------------------------------------
    # worker process supervision
    # ------------------------------------------------------------------
    def spawn_worker(self, version: str, role: str) -> WorkerHandle:
        get_preset(version)  # only declared presets may run
        instance_id = f"inst-{uuid.uuid4().hex[:10]}"
        token = secrets.token_hex(16)
        control_path = os.path.join(self.state_dir, f"ctrl-{instance_id}.sock")
        log_fh = open(os.path.join(self.state_dir, f"worker-{instance_id}.log"), "a")
        argv = [
            os.sys.executable,
            WORKER_SCRIPT,
            "--instance-id", instance_id,
            "--version", version,
            "--token", token,
            "--state-dir", self.state_dir,
            "--role", role,
        ]
        popen = subprocess.Popen(
            argv,
            cwd=PROJECT_DIR,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=log_fh,
            env=worker_env(),
            close_fds=True,
        )
        start_time = proc_start_time(popen.pid)
        self.db.insert_instance({
            "id": instance_id,
            "version": version,
            "role": role,
            "state": "running",
            "pid": popen.pid,
            "start_time": start_time,
            "token": token,
            "control_path": control_path,
            "created_at": now(),
            "note": None,
        })
        handle = WorkerHandle(
            instance_id=instance_id,
            version=version,
            role=role,
            control_path=control_path,
            token=token,
            pid=popen.pid,
            start_time=start_time,
            popen=popen,
        )
        with self._handles_lock:
            self._handles[instance_id] = handle
        # Wait until the worker really answers its authenticated control
        # socket instead of assuming the fork succeeded.
        deadline = time.time() + 15
        while time.time() < deadline:
            if popen.poll() is not None:
                self._mark_gone(handle, crashed=True, note="exited during startup")
                raise RuntimeError(f"worker {instance_id} exited during startup")
            pong = self._ping_handle(handle)
            if pong is not None:
                if role == "trial":
                    self.db.update_instance(
                        instance_id,
                        probe_host="127.0.0.1",
                        probe_port=pong.get("probe_port"),
                    )
                return handle
            time.sleep(0.1)
        raise RuntimeError(f"worker {instance_id} control socket never became ready")

    def _ping_handle(self, handle: WorkerHandle) -> Optional[dict]:
        if not os.path.exists(handle.control_path):
            return None
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(1.5)
        try:
            s.connect(handle.control_path)
            send_msg(s, {"op": "ping", "token": handle.token})
            reply = recv_msg(s)
            if not reply or reply.get("op") != "pong":
                return None
            if reply.get("instance_id") != handle.instance_id:
                return None
            return reply
        except OSError:
            return None
        finally:
            s.close()

    def _send_control(self, handle: WorkerHandle, payload: dict) -> bool:
        try:
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.settimeout(2)
            s.connect(handle.control_path)
            send_msg(s, {**payload, "token": handle.token})
            s.close()
            return True
        except OSError:
            return False

    def _liveness_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._liveness_sweep()
            except Exception as exc:  # supervision must never die silently
                self._log(f"liveness sweep error (continuing): {exc!r}")
            time.sleep(0.5)

    def _liveness_sweep(self) -> None:
        # Reap children first: an exited child stays a zombie (its
        # /proc/<pid> entry and start time remain visible) until the
        # parent waitpid()s it.  poll() is a non-blocking waitpid.
        with self._handles_lock:
            handles = list(self._handles.values())
        for handle in handles:
            if handle.popen is not None:
                try:
                    handle.popen.poll()
                except Exception:
                    pass
        for handle in handles:
            if self._stop.is_set():
                break
            pong = self._ping_handle(handle)
            if pong is not None:
                handle.alive = True
                handle.fail_streak = 0
                handle.last_pong = pong
                continue
            handle.fail_streak += 1
            if handle.instance_id in self._terminating:
                # Intentional shutdown: wait for exit, never call it a
                # crash and never flag its connections as crashed.
                still_alive = (
                    handle.pid is not None
                    and proc_start_time(handle.pid) == handle.start_time
                )
                if not still_alive:
                    self._mark_gone(
                        handle, crashed=False,
                        note="intentionally terminated",
                    )
                continue
            pid_alive = (
                handle.pid is not None
                and proc_start_time(handle.pid) == handle.start_time
            )
            if pid_alive:
                continue  # alive but momentarily unresponsive; do not touch it
            row = self.db.get_instance(handle.instance_id)
            if row is None or row["state"] in ("crashed", "exited", "cancelled"):
                continue
            crashed = row["state"] != "draining"
            self._mark_gone(
                handle,
                crashed=crashed,
                note=("process died" if crashed else "exited after draining"),
            )

    def _mark_gone(self, handle: WorkerHandle, crashed: bool, note: str) -> None:
        intentional = handle.instance_id in self._terminating
        if intentional:
            crashed = False
            note = note or "intentionally terminated"
        new_state = "cancelled" if intentional else ("crashed" if crashed else "exited")
        exit_code = None
        if handle.popen is not None:
            exit_code = handle.popen.poll()

        def _write(c):
            # Never overwrite a terminal state decided by an admin op.
            cur = c.execute(
                "SELECT state FROM instances WHERE id=?", (handle.instance_id,)
            ).fetchone()
            if cur is not None and cur["state"] not in (
                "crashed", "exited", "cancelled"
            ):
                c.execute(
                    "UPDATE instances SET state=?, exited_at=?, exit_code=?, note=? "
                    "WHERE id=?",
                    (new_state, now(), exit_code, note, handle.instance_id),
                )
            if crashed and not intentional:
                # Affected connections become visible; their requests are
                # deliberately NOT reassigned or replayed.
                c.execute(
                    "UPDATE connections SET state='crashed' "
                    "WHERE instance_id=? AND state='open'",
                    (handle.instance_id,),
                )
            # Reclaim whatever this process still held: executing requests
            # release their slots, and both waiting and executing requests
            # become terminated-by-worker-death records.  Ownership is
            # preserved.  Freed capacity is immediately offered to other
            # processes' waiting requests.
            self._terminate_requests_in_tx(
                c, handle.instance_id,
                "worker process died" if (crashed and not intentional)
                else "worker process exited",
            )
            grants.extend(self._grant_in_tx(c))

        grants: list[tuple[str, str]] = []
        self.db.tx(_write)
        self._notify_quota(granted=grants)
        handle.alive = False
        with self._handles_lock:
            self._handles.pop(handle.instance_id, None)
        self._log(f"{handle.instance_id} ({handle.version}) -> {new_state}: {note}")

    def _terminate_worker(self, handle: WorkerHandle) -> None:
        """Best-effort shutdown of a still-verified worker (cancel path)."""
        self._terminating.add(handle.instance_id)
        if self._ping_handle(handle) is not None:
            self._send_control(handle, {"op": "shutdown"})
        deadline = time.time() + 5
        while time.time() < deadline:
            if handle.popen is not None and handle.popen.poll() is not None:
                break
            if proc_start_time(handle.pid) != handle.start_time:
                break
            time.sleep(0.1)
        # Signal only when the incarnation still matches our record; a
        # recycled pid must never be killed.
        if handle.pid is not None and proc_start_time(handle.pid) == handle.start_time:
            try:
                os.kill(handle.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
            deadline = time.time() + 3
            while time.time() < deadline and proc_start_time(handle.pid) == handle.start_time:
                time.sleep(0.1)
        row = self.db.get_instance(handle.instance_id)
        if row is not None and row["state"] not in ("crashed", "exited", "cancelled"):
            self.db.update_instance(
                handle.instance_id, state="cancelled", exited_at=now(),
                note="cancelled before switch",
            )
        # An intentionally terminated process must not leak quota either.
        grants: list[tuple[str, str]] = []

        def _reclaim(c):
            self._terminate_requests_in_tx(
                c, handle.instance_id, "worker process terminated"
            )
            grants.extend(self._grant_in_tx(c))

        self.db.tx(_reclaim)
        self._notify_quota(granted=grants)
        with self._handles_lock:
            self._handles.pop(handle.instance_id, None)

    # ------------------------------------------------------------------
    # restart recovery
    # ------------------------------------------------------------------
    def _recover(self) -> None:
        rows = self.db.query(
            "SELECT * FROM instances WHERE state IN ('running','draining') ORDER BY created_at"
        )
        for row in rows:
            handle = self._reattach(row)
            if handle is None:
                continue
            with self._handles_lock:
                self._handles[handle.instance_id] = handle
            self._log(
                f"reattached {handle.instance_id} version={handle.version} "
                f"pid={handle.pid} state={row['state']}"
            )
        active_id = self.db.get_meta("active_instance_id")
        if active_id and active_id not in self._handles:
            self._log(f"active instance {active_id} is not live; new connections rejected "
                      "until rollback/activation")

    def _reattach(self, row) -> Optional[WorkerHandle]:
        pid = row["pid"]
        recorded_start = row["start_time"]
        # 1) kernel-level identity check: pid must exist with same start time
        if pid is None or proc_start_time(pid) != recorded_start:
            self._abandon_instance(row, "pid gone or recycled while manager was down")
            return None
        # 2) live protocol check through the worker's own control socket
        handle = WorkerHandle(
            instance_id=row["id"],
            version=row["version"],
            role=row["role"],
            control_path=row["control_path"],
            token=row["token"],
            pid=pid,
            start_time=recorded_start,
            popen=None,  # not our child anymore: never waitpid/kill blindly
        )
        pong = self._ping_handle(handle)
        if pong is None:
            self._abandon_instance(row, "control socket not answering after restart")
            return None
        if pong.get("pid") != pid or pong.get("version") != row["version"]:
            self._abandon_instance(row, "control identity mismatch after restart")
            return None
        handle.last_pong = pong
        handle.alive = True
        if row["role"] == "trial" and pong.get("probe_port"):
            self.db.update_instance(row["id"], probe_port=pong["probe_port"])
        return handle

    def _abandon_instance(self, row, reason: str) -> None:
        crashed = row["state"] != "draining"

        def _write(c):
            c.execute(
                "UPDATE instances SET state=?, exited_at=?, note=? WHERE id=?",
                ("crashed" if crashed else "exited", now(), reason, row["id"]),
            )
            if crashed:
                c.execute(
                    "UPDATE connections SET state='crashed' WHERE instance_id=? AND state='open'",
                    (row["id"],),
                )
            # A process found dead during recovery is treated exactly like
            # one found dead by the liveness loop: its slots are reclaimed
            # and its requests are terminated, never replayed.
            c.execute(
                "UPDATE requests SET quota_state='dead', terminated_at=?, "
                "terminated_reason=? WHERE instance_id=? "
                "AND quota_state IN ('waiting','granted')",
                (now(), reason, row["id"]),
            )
            grants.extend(self._grant_in_tx(c))

        grants: list[tuple[str, str]] = []
        self.db.tx(_write)
        self._notify_quota(granted=grants)
        self._log(f"abandoned {row['id']}: {reason}")

    # ------------------------------------------------------------------
    # admin operations
    # ------------------------------------------------------------------
    def activate(self, version: str) -> dict:
        try:
            get_preset(version)
        except KeyError as exc:
            raise HTTPException(400, str(exc))
        with self._op_lock:
            active_id = self.db.get_meta("active_instance_id")
            if active_id and active_id in self._handles:
                raise HTTPException(409, "an active version already exists; use publish/rollback")
            handle = self.spawn_worker(version, role="active")
            self.db.set_meta("active_instance_id", handle.instance_id)
            self.db.set_meta("active_version", version)
            self._log(f"activated {version} as {handle.instance_id}")
            return self._instance_view(handle.instance_id)

    def publish(self, version: str, required: Optional[int]) -> dict:
        try:
            get_preset(version)
        except KeyError as exc:
            raise HTTPException(400, str(exc))
        required = self.default_required if required is None else required
        if required < 1:
            raise HTTPException(400, "required probe count must be >= 1")
        with self._op_lock:
            if self.db.active_publish() is not None:
                raise HTTPException(409, "another publication is already probing")
            handle = self.spawn_worker(version, role="trial")
            pub_id = f"pub-{uuid.uuid4().hex[:10]}"
            self.db.insert_publish({
                "id": pub_id,
                "version": version,
                "trial_id": handle.instance_id,
                "required": required,
                "state": "probing",
                "created_at": now(),
            })
            self._log(f"published {version} trial {handle.instance_id} needs {required} probes")
            return self._publish_view(pub_id)

    def switch(self, publish_id: str) -> dict:
        with self._op_lock:
            pub = self.db.get_publish(publish_id)
            if pub is None:
                raise HTTPException(404, "unknown publication")
            if pub["state"] != "probing":
                # A switched/cancelled publication can never be rewritten.
                raise HTTPException(409, f"publication already {pub['state']}")
            if pub["probe_count"] < pub["required"]:
                raise HTTPException(
                    409,
                    f"probe gate not met: {pub['probe_count']}/{pub['required']}",
                )
            trial = self.db.get_instance(pub["trial_id"])
            if trial is None or trial["state"] != "running":
                raise HTTPException(409, "trial instance is not running")
            old_id = self.db.get_meta("active_instance_id")
            old_row = self.db.get_instance(old_id) if old_id else None
            switch_id = f"sw-{uuid.uuid4().hex[:10]}"

            def _write(c):
                c.execute(
                    "UPDATE instances SET role='active' WHERE id=?", (trial["id"],)
                )
                c.execute(
                    "UPDATE publishes SET state='switched', switched_at=? WHERE id=?",
                    (now(), publish_id),
                )
                c.execute(
                    "INSERT INTO switches(id,from_version,to_version,instance_id,kind,at) "
                    "VALUES(?,?,?,?,?,?)",
                    (switch_id,
                     old_row["version"] if old_row else None,
                     pub["version"], trial["id"], "publish", now()),
                )
                if old_row is not None:
                    c.execute(
                        "UPDATE instances SET state='draining' WHERE id=?",
                        (old_row["id"],),
                    )
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('active_instance_id',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(trial["id"]),),
                )
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('active_version',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(pub["version"]),),
                )

            self.db.tx(_write)
            if old_row is not None:
                old_handle = self._handles.get(old_row["id"])
                if old_handle is not None:
                    self._send_control(old_handle, {"op": "drain"})
            new_handle = self._handles.get(trial["id"])
            if new_handle is not None:
                new_handle.role = "active"
                # The trial becomes the accepting version: its own probe
                # listener is no longer part of the gate, close it.
                self._send_control(new_handle, {"op": "promote"})
            self._log(f"switch {old_row['version'] if old_row else None} -> {pub['version']}")
            return self._publish_view(publish_id)

    def cancel(self, publish_id: str) -> dict:
        with self._op_lock:
            pub = self.db.get_publish(publish_id)
            if pub is None:
                raise HTTPException(404, "unknown publication")
            if pub["state"] != "probing":
                raise HTTPException(409, f"publication already {pub['state']}; cannot cancel")

            def _write(c):
                cur = c.execute(
                    "SELECT state FROM publishes WHERE id=?", (publish_id,)
                ).fetchone()
                if cur["state"] != "probing":
                    return False
                c.execute(
                    "UPDATE publishes SET state='cancelled', cancelled_at=? WHERE id=?",
                    (now(), publish_id),
                )
                return True

            won = self.db.tx(_write)
            if not won:
                raise HTTPException(409, "publication was switched concurrently")
            handle = self._handles.get(pub["trial_id"])
            if handle is not None:
                self._terminate_worker(handle)
            else:
                self.db.update_instance(
                    pub["trial_id"], state="cancelled", exited_at=now(),
                    note="cancelled before switch (already gone)",
                )
            self.db.execute(
                "UPDATE connections SET state='closed', closed_at=? "
                "WHERE instance_id=? AND state='open'",
                (now(), pub["trial_id"]),
            )
            self._log(f"cancelled publication {publish_id}; trial removed")
            return self._publish_view(publish_id)

    def rollback(self, version: str) -> dict:
        try:
            get_preset(version)
        except KeyError as exc:
            raise HTTPException(400, str(exc))
        with self._op_lock:
            current_version = self.db.get_meta("active_version")
            if current_version == version:
                raise HTTPException(409, f"{version} is already the active version")
            old_id = self.db.get_meta("active_instance_id")
            old_row = self.db.get_instance(old_id) if old_id else None
            handle = self.spawn_worker(version, role="active")
            switch_id = f"sw-{uuid.uuid4().hex[:10]}"

            def _write(c):
                c.execute(
                    "INSERT INTO switches(id,from_version,to_version,instance_id,kind,at) "
                    "VALUES(?,?,?,?,?,?)",
                    (switch_id, current_version, version, handle.instance_id, "rollback", now()),
                )
                if old_row is not None and old_row["state"] in ("running", "draining"):
                    c.execute(
                        "UPDATE instances SET state='draining' WHERE id=?",
                        (old_row["id"],),
                    )
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('active_instance_id',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(handle.instance_id),),
                )
                c.execute(
                    "INSERT INTO meta(key,value) VALUES('active_version',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (json.dumps(version),),
                )

            self.db.tx(_write)
            if old_row is not None:
                old_handle = self._handles.get(old_row["id"])
                if old_handle is not None:
                    self._send_control(old_handle, {"op": "drain"})
            self._log(f"rollback {current_version} -> {version}")
            return self._instance_view(handle.instance_id)

    def pause_request(self, request_id: str, note: Optional[str]) -> dict:
        with self._op_lock:
            # The hold row exists before registration too: _rpc_register
            # consults it, so a pre-registered pause still takes effect.
            self.db.execute(
                "INSERT INTO paused_requests(request_id,held_at) VALUES(?,?) "
                "ON CONFLICT(request_id) DO NOTHING",
                (request_id, now()),
            )
            req = self.db.get_request(request_id)
            if req is not None:
                self.db.execute("UPDATE requests SET paused=1 WHERE id=?", (request_id,))
            self._log(f"pause registered for {request_id}")
            return {"request_id": request_id, "paused": True, "note": note}

    def release_request(self, request_id: str) -> dict:
        with self._op_lock:
            req = self.db.get_request(request_id)
            updated = self.db.one(
                "UPDATE paused_requests SET released_at=? WHERE request_id=? "
                "AND released_at IS NULL RETURNING request_id",
                (now(), request_id),
            )
            if req is not None:
                handle = self._handles.get(req["instance_id"])
                if handle is not None:
                    self._send_control(handle, {"op": "release", "request_id": request_id})
                self.db.execute("UPDATE requests SET paused=0 WHERE id=?", (request_id,))
            self._log(f"released {request_id} (existed={updated is not None})")
            return {"request_id": request_id, "released": True, "had_hold": updated is not None}

    # ------------------------------------------------------------------
    # views
    # ------------------------------------------------------------------
    def _instance_view(self, instance_id: str) -> dict:
        row = self.db.get_instance(instance_id)
        if row is None:
            raise HTTPException(404, "unknown instance")
        d = dict(row)
        handle = self._handles.get(instance_id)
        d["live"] = handle is not None and handle.alive
        if handle is not None and handle.last_pong:
            d["active_connections"] = handle.last_pong.get("active_connections")
            d["draining_pong"] = handle.last_pong.get("draining")
        conns = self.db.query(
            "SELECT COUNT(*) AS n FROM connections WHERE instance_id=?", (instance_id,)
        )[0]["n"]
        open_conns = self.db.query(
            "SELECT COUNT(*) AS n FROM connections WHERE instance_id=? AND state='open'",
            (instance_id,),
        )[0]["n"]
        unacked = self.db.query(
            "SELECT COUNT(*) AS n FROM requests WHERE instance_id=? AND acked=0",
            (instance_id,),
        )[0]["n"]
        d["connections_total"] = conns
        d["connections_open"] = open_conns
        d["unacked_requests"] = unacked
        return d

    def _publish_view(self, publish_id: str) -> dict:
        row = self.db.get_publish(publish_id)
        return dict(row) if row else None

    def status(self) -> dict:
        active_id = self.db.get_meta("active_instance_id")
        instances = [
            self._instance_view(r["id"])
            for r in self.db.query("SELECT id FROM instances ORDER BY created_at")
        ]
        pub = self.db.active_publish()
        unacked = self.db.query(
            "SELECT r.* FROM requests r WHERE r.acked=0 ORDER BY r.registered_at"
        )
        crashed = self.db.query(
            "SELECT * FROM connections WHERE state='crashed' ORDER BY accepted_at"
        )
        return {
            "front": {
                "host": self.host,
                "port": self.port,
                "listening": self.front_sock is not None and not self._stop.is_set(),
            },
            "active_version": self.db.get_meta("active_version"),
            "active_instance_id": active_id,
            "active_live": active_id in self._handles if active_id else False,
            "active_publication": dict(pub) if pub else None,
            "presets": sorted(PRESETS),
            "instances": instances,
            "quota": self.quota_status(),
            "unacked_requests": [self.db.request_view(r) for r in unacked],
            "crashed_connections": [dict(r) for r in crashed],
            "counts": {
                "requests_total": self.db.query("SELECT COUNT(*) n FROM requests")[0]["n"],
                "requests_acked": self.db.query("SELECT COUNT(*) n FROM requests WHERE acked=1")[0]["n"],
                "connections_open": self.db.query(
                    "SELECT COUNT(*) n FROM connections WHERE state='open'"
                )[0]["n"],
            },
        }

    def teardown(self) -> None:
        """Full stop including workers (test support / explicit admin action)."""
        self._log("teardown: shutting workers down")
        with self._handles_lock:
            handles = list(self._handles.values())
        for handle in handles:
            self._terminating.add(handle.instance_id)
            if self._ping_handle(handle) is not None:
                self._send_control(handle, {"op": "shutdown"})
        deadline = time.time() + 6
        while time.time() < deadline:
            alive = [
                h for h in handles
                if h.pid is not None and proc_start_time(h.pid) == h.start_time
            ]
            if not alive:
                break
            time.sleep(0.2)
        for handle in handles:
            if handle.pid is not None and proc_start_time(handle.pid) == handle.start_time:
                try:
                    os.kill(handle.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
        self.stop()

    def _log(self, msg: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')}] manager {msg}\n"
        with open(os.path.join(self.state_dir, "manager.log"), "a") as fh:
            fh.write(line)


def worker_env() -> dict:
    # Workers need only the standard library; pass a minimal, explicit env.
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "PYTHONHASHSEED": "0",
        "LANG": os.environ.get("LANG", "C.UTF-8"),
    }


# -----------------------------------------------------------------------
# FastAPI wiring
# -----------------------------------------------------------------------
def create_app(service: ManagerService) -> FastAPI:
    app = FastAPI(title="live-reload process manager", version="1.0")
    app.state.service = service

    @app.get("/healthz")
    def healthz():
        return {"ok": True, "ready": service._ready.is_set()}

    @app.post("/activate")
    def activate(body: ActivateBody):
        return service.activate(body.version)

    @app.post("/publish")
    def publish(body: PublishBody):
        return service.publish(body.version, body.required)

    @app.post("/publish/{publish_id}/switch")
    def switch(publish_id: str):
        return service.switch(publish_id)

    @app.post("/publish/{publish_id}/cancel")
    def cancel(publish_id: str):
        return service.cancel(publish_id)

    @app.post("/rollback")
    def rollback(body: RollbackBody):
        return service.rollback(body.version)

    @app.get("/status")
    def status():
        return service.status()

    @app.get("/instances")
    def instances():
        return [
            service._instance_view(r["id"])
            for r in service.db.query("SELECT id FROM instances ORDER BY created_at")
        ]

    @app.get("/instances/{instance_id}")
    def instance_detail(instance_id: str):
        return service._instance_view(instance_id)

    @app.get("/connections")
    def connections(instance_id: Optional[str] = None, state: Optional[str] = None):
        sql = "SELECT * FROM connections WHERE 1=1"
        args: list = []
        if instance_id:
            sql += " AND instance_id=?"
            args.append(instance_id)
        if state:
            sql += " AND state=?"
            args.append(state)
        sql += " ORDER BY accepted_at"
        return [dict(r) for r in service.db.query(sql, tuple(args))]

    @app.get("/requests")
    def requests_view(acked: Optional[int] = None, instance_id: Optional[str] = None):
        sql = "SELECT * FROM requests WHERE 1=1"
        args: list = []
        if acked is not None:
            sql += " AND acked=?"
            args.append(1 if acked else 0)
        if instance_id:
            sql += " AND instance_id=?"
            args.append(instance_id)
        sql += " ORDER BY registered_at"
        return [service.db.request_view(r)
                for r in service.db.query(sql, tuple(args))]

    @app.get("/publishes")
    def publishes():
        return [dict(r) for r in service.db.query("SELECT * FROM publishes ORDER BY created_at")]

    @app.get("/switches")
    def switches():
        return [dict(r) for r in service.db.query("SELECT * FROM switches ORDER BY at")]

    # ---- shared execution quota (admin API) --------------------------
    @app.get("/quota")
    def quota_status():
        return service.quota_status()

    @app.put("/quota/config")
    def quota_config(body: QuotaConfigBody):
        """Enable the quota and set every business group's limit.

        Must be called before the deployment starts taking business
        traffic; afterwards individual limits may still be changed.
        """
        return service.configure_quota(body.groups, body.global_limit)

    @app.put("/quota/groups/{group}")
    def quota_group_limit(group: str, body: GroupLimitBody):
        return service.set_quota_limit(group, body.limit)

    @app.put("/quota/global")
    def quota_global_limit(body: GroupLimitBody):
        return service.set_global_limit(body.limit)

    @app.post("/quota/disable")
    def quota_disable():
        return service.disable_quota()

    @app.get("/quota/waiting")
    def quota_waiting():
        return service.quota_status()["waiting"]

    @app.get("/quota/executing")
    def quota_executing():
        return service.quota_status()["executing"]

    @app.post("/quota/requests/{request_id}/cancel")
    def quota_cancel(request_id: str):
        return service.cancel_request(request_id)

    @app.post("/requests/{request_id}/pause")
    def pause_request(request_id: str, body: Optional[PauseBody] = None):
        note = body.note if body is not None else None
        return service.pause_request(request_id, note)

    @app.post("/requests/{request_id}/release")
    def release_request(request_id: str):
        return service.release_request(request_id)

    @app.post("/system/teardown")
    def teardown():
        # Run off the request thread so the HTTP response can flush first.
        threading.Timer(0.3, service.teardown).start()
        return {"ok": True, "shutdown_scheduled": True}

    return app


# -----------------------------------------------------------------------
# entrypoint
# -----------------------------------------------------------------------
def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--state-dir", required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=0, help="business TCP port; 0 = ephemeral")
    p.add_argument("--http-port", type=int, default=0)
    p.add_argument("--required-probes", type=int, default=3)
    args = p.parse_args()

    service = ManagerService(args.state_dir, args.host, args.port, args.required_probes)
    app = create_app(service)
    config = uvicorn.Config(
        app, host="127.0.0.1", port=args.http_port,
        log_level="warning", lifespan="on",
    )
    server = uvicorn.Server(config)
    service.uvicorn_server = server

    def _sigterm(signum, frame):
        service.stop()
        server.should_exit = True

    signal.signal(signal.SIGTERM, _sigterm)
    signal.signal(signal.SIGINT, _sigterm)

    service.start()
    # Publish the actual endpoints for test harnesses.
    service.http_port = server.config.port if server.config.port else None

    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started and not service._stop.is_set():
        time.sleep(0.02)
    for s in server.servers:
        for sock in getattr(s, "sockets", []):
            service.http_port = sock.getsockname()[1]
            break
        break
    with open(service.http_info_path, "w") as fh:
        json.dump({
            "http_port": service.http_port,
            "front_host": service.host,
            "front_port": service.port,
            "pid": os.getpid(),
        }, fh)
    service._log(f"http api on 127.0.0.1:{service.http_port}")

    try:
        while not service._stop.is_set():
            time.sleep(0.2)
    finally:
        server.should_exit = True
        thread.join(timeout=5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
