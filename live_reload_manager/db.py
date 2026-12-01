"""SQLite persistence for the manager service.

Every state transition that has an externally-visible semantic meaning
(request registration, ACK, publication, switch, rollback, connection
lifecycle) is written here before the corresponding action happens.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS instances(
    id              TEXT PRIMARY KEY,
    version         TEXT NOT NULL,
    role            TEXT NOT NULL,            -- 'active' | 'trial'
    state           TEXT NOT NULL,            -- running|draining|crashed|exited|cancelled
    pid             INTEGER,
    start_time      REAL,
    token           TEXT NOT NULL,
    control_path    TEXT NOT NULL,
    probe_host      TEXT,
    probe_port      INTEGER,
    created_at      REAL NOT NULL,
    exited_at       REAL,
    exit_code       INTEGER,
    note            TEXT
);
CREATE TABLE IF NOT EXISTS publishes(
    id           TEXT PRIMARY KEY,
    version      TEXT NOT NULL,
    trial_id     TEXT NOT NULL,
    required     INTEGER NOT NULL,
    probe_count  INTEGER NOT NULL DEFAULT 0,
    state        TEXT NOT NULL,               -- probing|switched|cancelled
    created_at   REAL NOT NULL,
    switched_at  REAL,
    cancelled_at REAL
);
CREATE TABLE IF NOT EXISTS switches(
    id          TEXT PRIMARY KEY,
    from_version TEXT,
    to_version  TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    kind        TEXT NOT NULL,                -- 'publish' | 'rollback'
    at          REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS connections(
    id           TEXT PRIMARY KEY,
    instance_id  TEXT NOT NULL,
    version      TEXT NOT NULL,
    accepted_at  REAL NOT NULL,
    closed_at    REAL,
    state        TEXT NOT NULL,               -- open|closed|crashed
    peer         TEXT
);
CREATE TABLE IF NOT EXISTS requests(
    id             TEXT PRIMARY KEY,
    conn_id        TEXT NOT NULL,
    instance_id    TEXT NOT NULL,
    version        TEXT NOT NULL,
    content        TEXT NOT NULL,
    registered_at  REAL NOT NULL,
    completed_at   REAL,
    acked_at       REAL,
    acked          INTEGER NOT NULL DEFAULT 0,
    paused         INTEGER NOT NULL DEFAULT 0,
    -- Quota bookkeeping.  quota_state is NULL for requests that never
    -- participate in the shared execution quota (quota disabled, or a
    -- health/probe request).  Otherwise it moves
    -- waiting -> granted -> completed, or waiting -> cancelled, or
    -- waiting|granted -> dead (owning worker process died).
    group_name       TEXT NOT NULL DEFAULT 'default',
    is_probe         INTEGER NOT NULL DEFAULT 0,
    quota_state      TEXT,
    quota_granted_at REAL,
    quota_released_at REAL,
    cancelled_at     REAL,
    cancel_reason    TEXT,
    terminated_at    REAL,
    terminated_reason TEXT
);
CREATE TABLE IF NOT EXISTS paused_requests(
    request_id TEXT PRIMARY KEY,
    held_at    REAL NOT NULL,
    released_at REAL
);
-- Persistent background jobs live in their own ID space.  An accepted job
-- is durable immediately (status 'waiting'); once it gains execution
-- eligibility a concrete worker *attempt* takes it.  A job gets at most two
-- attempts: if the process of attempt 1 dies before the result is durable it
-- is requeued at the tail; if attempt 2 dies the job is terminated.
CREATE TABLE IF NOT EXISTS jobs(
    id                TEXT PRIMARY KEY,
    content           TEXT NOT NULL,
    group_name        TEXT NOT NULL DEFAULT 'default',
    status            TEXT NOT NULL,          -- waiting|taken|succeeded|terminated
    attempt_no        INTEGER NOT NULL DEFAULT 0,
    instance_id       TEXT,
    version           TEXT,
    result            TEXT,
    result_version    TEXT,
    terminated_reason TEXT,
    created_at        REAL NOT NULL,
    enqueued_at       REAL NOT NULL,          -- tail of the waiting queue
    taken_at          REAL,
    completed_at      REAL,
    terminated_at     REAL
);
CREATE TABLE IF NOT EXISTS job_attempts(
    job_id      TEXT NOT NULL,
    attempt_no  INTEGER NOT NULL,
    instance_id TEXT NOT NULL,
    version     TEXT NOT NULL,
    state       TEXT NOT NULL,                -- taken|succeeded|dead
    taken_at    REAL NOT NULL,
    finished_at REAL,
    result      TEXT,
    reason      TEXT,
    PRIMARY KEY(job_id, attempt_no)
);
-- Downstream pull subscriptions for job-final-state notifications.  A
-- subscription is created for a set of business groups, may have that set
-- replaced, and may be closed permanently (never reopened; a downstream
-- that comes back gets a brand-new id).
CREATE TABLE IF NOT EXISTS subscriptions(
    id         TEXT PRIMARY KEY,
    name       TEXT,
    group_set  TEXT NOT NULL,           -- JSON array of business group names
    state      TEXT NOT NULL,           -- 'active' | 'closed'
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    closed_at  REAL
);
-- One event per job final state (success, or termination after the retry
-- budget is spent), created inside the SAME transaction that persists the
-- final state.  Its id is the stable notification id every matching
-- subscription sees.  UNIQUE(job_id) makes repeated emission attempts
-- harmless (duplicate worker reports never reach this code anyway).
CREATE TABLE IF NOT EXISTS notification_events(
    id                TEXT PRIMARY KEY,
    job_id            TEXT NOT NULL UNIQUE,
    group_name        TEXT NOT NULL,
    outcome           TEXT NOT NULL,      -- 'succeeded' | 'terminated'
    result            TEXT,
    result_version    TEXT,
    terminated_reason TEXT,
    final_at          REAL NOT NULL,      -- when the final state became durable
    seq               INTEGER NOT NULL UNIQUE,  -- durable final-state order
    created_at        REAL NOT NULL
);
-- Per-subscription copy of a notification.  The whole row is deleted (via
-- cascade) once every subscription acknowledged or abandoned the event.
CREATE TABLE IF NOT EXISTS notification_deliveries(
    notification_id  TEXT NOT NULL REFERENCES notification_events(id) ON DELETE CASCADE,
    subscription_id  TEXT NOT NULL,
    seq              INTEGER NOT NULL,    -- copy of the event's seq (indexed order)
    state            TEXT NOT NULL,       -- pending|claimed|acked|abandoned
    claim_token      TEXT,
    claimed_at       REAL,
    claim_expires_at REAL,
    acked_at         REAL,
    created_at       REAL NOT NULL,
    PRIMARY KEY(notification_id, subscription_id)
);
"""

# Indexes must be created only after the additive migrations ran, because an
# old state directory's requests table does not have the new columns yet.
INDEXES = """
CREATE INDEX IF NOT EXISTS idx_requests_quota
    ON requests(quota_state, registered_at);
CREATE INDEX IF NOT EXISTS idx_requests_instance
    ON requests(instance_id, quota_state);
-- Claims only ever touch the calling subscription's own rows; they never
-- scan the jobs table or other subscriptions' backlog.
CREATE INDEX IF NOT EXISTS idx_deliveries_claim
    ON notification_deliveries(subscription_id, state, claim_expires_at, seq);
"""

# Columns added after the first schema version; existing state directories
# are migrated in place so a manager upgrade does not lose queued requests.
_REQUEST_MIGRATIONS = [
    ("group_name", "TEXT NOT NULL DEFAULT 'default'"),
    ("is_probe", "INTEGER NOT NULL DEFAULT 0"),
    ("quota_state", "TEXT"),
    ("quota_granted_at", "REAL"),
    ("quota_released_at", "REAL"),
    ("cancelled_at", "REAL"),
    ("cancel_reason", "TEXT"),
    ("terminated_at", "REAL"),
    ("terminated_reason", "TEXT"),
]


def now() -> float:
    return time.time()


class DB:
    """Thin serialized wrapper around a single SQLite connection."""

    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        self._migrate()

    def _migrate(self) -> None:
        """Apply additive column migrations to an older state directory."""
        with self._lock:
            cols = {
                r["name"]
                for r in self.conn.execute("PRAGMA table_info(requests)").fetchall()
            }
            for name, decl in _REQUEST_MIGRATIONS:
                if name not in cols:
                    self.conn.execute(
                        f"ALTER TABLE requests ADD COLUMN {name} {decl}"
                    )
            self.conn.executescript(INDEXES)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    # -- generic helpers --------------------------------------------------
    def query(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            return list(self.conn.execute(sql, args).fetchall())

    def one(self, sql: str, args: tuple = ()) -> Optional[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(sql, args).fetchone()

    def execute(self, sql: str, args: tuple = ()) -> None:
        with self._lock:
            self.conn.execute(sql, args)

    def tx(self, fn):
        """Run fn() inside an immediate write transaction with the lock."""
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                result = fn(self.conn)
                self.conn.execute("COMMIT")
                return result
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    # -- meta -------------------------------------------------------------
    def get_meta(self, key: str, default: Any = None) -> Any:
        row = self.one("SELECT value FROM meta WHERE key=?", (key,))
        if row is None:
            return default
        return json.loads(row["value"])

    def set_meta(self, key: str, value: Any) -> None:
        self.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value)),
        )

    # -- instances --------------------------------------------------------
    def insert_instance(self, r: dict) -> None:
        self.execute(
            "INSERT INTO instances(id,version,role,state,pid,start_time,token,"
            "control_path,probe_host,probe_port,created_at,note) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                r["id"], r["version"], r["role"], r["state"], r.get("pid"),
                r.get("start_time"), r["token"], r["control_path"],
                r.get("probe_host"), r.get("probe_port"), r["created_at"],
                r.get("note"),
            ),
        )

    def update_instance(self, instance_id: str, **fields) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k}=?" for k in fields)
        self.execute(
            f"UPDATE instances SET {cols} WHERE id=?",
            (*fields.values(), instance_id),
        )

    def get_instance(self, instance_id: str) -> Optional[sqlite3.Row]:
        return self.one("SELECT * FROM instances WHERE id=?", (instance_id,))

    def instances_by_version(self, version: str) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM instances WHERE version=? ORDER BY created_at", (version,)
        )

    def running_instances(self) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM instances WHERE state IN ('running','draining') "
            "ORDER BY created_at"
        )

    # -- publishes --------------------------------------------------------
    def insert_publish(self, r: dict) -> None:
        self.execute(
            "INSERT INTO publishes(id,version,trial_id,required,probe_count,"
            "state,created_at) VALUES(?,?,?,?,?,?,?)",
            (r["id"], r["version"], r["trial_id"], r["required"],
             r.get("probe_count", 0), r["state"], r["created_at"]),
        )

    def get_publish(self, publish_id: str) -> Optional[sqlite3.Row]:
        return self.one("SELECT * FROM publishes WHERE id=?", (publish_id,))

    def active_publish(self) -> Optional[sqlite3.Row]:
        return self.one("SELECT * FROM publishes WHERE state='probing' ORDER BY created_at DESC LIMIT 1")

    # -- connections / requests ------------------------------------------
    def insert_connection(self, r: dict) -> None:
        self.execute(
            "INSERT INTO connections(id,instance_id,version,accepted_at,state,peer) "
            "VALUES(?,?,?,?,?,?)",
            (r["id"], r["instance_id"], r["version"], r["accepted_at"],
             r["state"], r.get("peer")),
        )

    def insert_request(self, r: dict) -> None:
        self.execute(
            "INSERT INTO requests(id,conn_id,instance_id,version,content,"
            "registered_at,paused) VALUES(?,?,?,?,?,?,?)",
            (r["id"], r["conn_id"], r["instance_id"], r["version"],
             r["content"], r["registered_at"], 1 if r.get("paused") else 0),
        )

    def get_request(self, request_id: str) -> Optional[sqlite3.Row]:
        return self.one("SELECT * FROM requests WHERE id=?", (request_id,))

    def open_connections_of(self, instance_id: str) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM connections WHERE instance_id=? AND state='open'",
            (instance_id,),
        )

    def unacked_requests_of(self, instance_id: str) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM requests WHERE instance_id=? AND acked=0 ORDER BY registered_at",
            (instance_id,),
        )

    # -- background jobs --------------------------------------------------
    def get_job(self, job_id: str) -> Optional[sqlite3.Row]:
        return self.one("SELECT * FROM jobs WHERE id=?", (job_id,))

    def job_attempts(self, job_id: str) -> list[sqlite3.Row]:
        return self.query(
            "SELECT * FROM job_attempts WHERE job_id=? ORDER BY attempt_no", (job_id,)
        )

    def job_view(self, row: sqlite3.Row, with_attempts: bool = True) -> dict:
        d = dict(row)
        if with_attempts:
            d["attempts"] = [dict(r) for r in self.job_attempts(row["id"])]
        return d

    # -- quota configuration (stored as meta JSON) -----------------------
    def get_quota_config(self) -> dict:
        return self.get_meta(
            "quota", {"enabled": False, "global_limit": 0, "groups": {}}
        )

    def set_quota_config(self, cfg: dict) -> None:
        self.set_meta("quota", cfg)

    def quota_view(self, per_group: Optional[dict] = None) -> dict:
        cfg = self.get_quota_config()
        groups = cfg.get("groups") or {}
        if per_group is None:
            per_group = {
                name: self.group_usage(name, groups[name]["limit"])
                for name in sorted(groups)
            }
        total_limit = int(cfg.get("global_limit", 0))
        executing = self.query(
            "SELECT * FROM requests WHERE quota_state='granted' "
            "ORDER BY quota_granted_at, registered_at, id"
        )
        waiting = self.query(
            "SELECT * FROM requests WHERE quota_state='waiting' "
            "ORDER BY registered_at, id"
        )
        job_executing = self.query(
            "SELECT * FROM jobs WHERE status='taken' ORDER BY taken_at, id"
        )
        job_waiting = self.query(
            "SELECT * FROM jobs WHERE status='waiting' ORDER BY enqueued_at, id"
        )
        total_in_use = len(executing) + len(job_executing)
        return {
            "enabled": bool(cfg.get("enabled")),
            "global": {
                "limit": total_limit,
                "in_use": total_in_use,
                "available": max(0, total_limit - total_in_use),
            },
            "groups": per_group,
            "waiting": [self.request_view(r) for r in waiting],
            "executing": [self.request_view(r) for r in executing],
            # Background jobs occupy the same two-level pool; they are
            # exposed separately (own ID space) but counted in the totals.
            "jobs_waiting": [dict(r) for r in job_waiting],
            "jobs_executing": [dict(r) for r in job_executing],
        }

    def group_usage(self, group: str, limit: int) -> dict:
        waiting = self.one(
            "SELECT COUNT(*) n FROM requests WHERE quota_state='waiting' AND group_name=?",
            (group,),
        )["n"]
        executing = self.one(
            "SELECT COUNT(*) n FROM requests WHERE quota_state='granted' AND group_name=?",
            (group,),
        )["n"]
        jobs_waiting = self.one(
            "SELECT COUNT(*) n FROM jobs WHERE status='waiting' AND group_name=?",
            (group,),
        )["n"]
        jobs_taken = self.one(
            "SELECT COUNT(*) n FROM jobs WHERE status='taken' AND group_name=?",
            (group,),
        )["n"]
        return {
            "group": group,
            "limit": limit,
            "waiting": waiting + jobs_waiting,
            "executing": executing + jobs_taken,
            "cancelled": self.one(
                "SELECT COUNT(*) n FROM requests "
                "WHERE cancelled_at IS NOT NULL AND group_name=?",
                (group,),
            )["n"],
            "terminated": self.one(
                "SELECT COUNT(*) n FROM requests "
                "WHERE terminated_at IS NOT NULL AND group_name=?",
                (group,),
            )["n"]
            + self.one(
                "SELECT COUNT(*) n FROM jobs WHERE status='terminated' AND group_name=?",
                (group,),
            )["n"],
            "completed": self.one(
                "SELECT COUNT(*) n FROM requests "
                "WHERE completed_at IS NOT NULL AND group_name=?",
                (group,),
            )["n"]
            + self.one(
                "SELECT COUNT(*) n FROM jobs WHERE status='succeeded' AND group_name=?",
                (group,),
            )["n"],
        }

    def request_view(self, row: sqlite3.Row) -> dict:
        """Durable request row with its externally meaningful outcome."""
        d = dict(row)
        if d.get("terminated_at"):
            d["outcome"] = "worker_died"
        elif d.get("cancelled_at"):
            d["outcome"] = "cancelled_while_waiting"
        elif d.get("completed_at"):
            d["outcome"] = "completed"
        elif d.get("quota_state") == "granted":
            d["outcome"] = "executing"
        elif d.get("quota_state") == "waiting":
            d["outcome"] = "waiting"
        else:
            d["outcome"] = "in_progress"
        d["quota_active"] = d.get("quota_state") is not None
        return d
