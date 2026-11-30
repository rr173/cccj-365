"""Managed worker process.

A worker is an independent OS process spawned by the manager.  It never
listens on the public service port itself: the manager accepts TCP
connections there and passes each accepted socket to the worker over a
Unix domain socket using SCM_RIGHTS.  From that moment the worker owns
the real file descriptor and handles the whole lifetime of the
connection, so a connection can never cross versions.

Wire protocol on business connections (newline-delimited JSON)::

    request : {"id": "<str>", "content": "<str>"}
    reply   : {"id": "<str>", "version": "<str>", "result": "<str>"}
    ack     : {"type": "ack", "id": "<str>"}
    ackreply: {"type": "ack", "id": "<str>", "acked": true}

All durable state (request registration, ACK, connection lifecycle) is
written by the *manager* into SQLite; the worker only performs work and
proxies persistence through RPC, waiting for the manager's confirmation
before telling the client anything about durability.
"""
from __future__ import annotations

import argparse
import json
import os
import queue
import secrets
import socket
import struct
import threading
import time
import uuid
from typing import Optional

# This file lives in the project directory; make sibling imports work even
# when the interpreter was started with -I (isolated mode) from elsewhere.
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in os.sys.path:
    os.sys.path.insert(0, _HERE)

from common import proc_start_time, recv_msg, send_msg  # noqa: E402
from presets import get_preset  # noqa: E402


class RPCError(RuntimeError):
    pass


class ManagerRPC:
    """Length-prefixed JSON RPC channel to the manager, auto-reconnecting."""

    def __init__(self, rpc_path: str, hello: dict, log):
        self.rpc_path = rpc_path
        self.hello = hello
        self.log = log
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._pending: dict[int, queue.Queue] = {}
        self._pend_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._write_lock = threading.Lock()
        self._connected = threading.Event()
        self._stop = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._run, name="rpc-conn", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._sock:
                self._sock.close()
        except OSError:
            pass

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    def wait_connected(self, timeout: Optional[float] = None) -> bool:
        return self._connected.wait(timeout)

    def _connect(self) -> socket.socket:
        while not self._stop.is_set():
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                s.connect(self.rpc_path)
                send_msg(s, {"op": "hello", **self.hello})
                reply = recv_msg(s)
                if not reply or not reply.get("ok"):
                    raise ConnectionError(f"hello rejected: {reply}")
                return s
            except OSError as exc:
                s.close()
                self.log(f"rpc connect failed ({exc}); retrying")
                time.sleep(0.2)
        raise RPCError("rpc client stopped")

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                sock = self._connect()
            except RPCError:
                return
            self._sock = sock
            self._connected.set()
            self.log("rpc connected to manager")
            try:
                while not self._stop.is_set():
                    msg = recv_msg(sock)
                    if msg is None:
                        raise ConnectionError("manager closed rpc")
                    self._dispatch(msg)
            except (OSError, ConnectionError, ValueError) as exc:
                self.log(f"rpc lost: {exc}")
            finally:
                self._connected.clear()
                self._sock = None
                with self._pend_lock:
                    for q in self._pending.values():
                        q.put(None)
                    self._pending.clear()
                try:
                    sock.close()
                except OSError:
                    pass

    def _dispatch(self, msg: dict) -> None:
        seq = msg.get("seq")
        if seq is None:
            return
        with self._pend_lock:
            q = self._pending.pop(seq, None)
        if q is not None:
            q.put(msg)

    def call(self, payload: dict, timeout: float = 30.0) -> dict:
        """Synchronous RPC; transparently waits for manager recovery."""
        deadline = time.time() + timeout
        while True:
            if self._stop.is_set():
                raise RPCError("worker stopping")
            self.wait_connected(timeout=max(0.05, min(1.0, deadline - time.time())))
            sock = self._sock
            if sock is None:
                continue
            with self._seq_lock:
                self._seq += 1
                seq = self._seq
            q: queue.Queue = queue.Queue(maxsize=1)
            with self._pend_lock:
                self._pending[seq] = q
            try:
                with self._write_lock:
                    send_msg(sock, {"seq": seq, **payload})
                remaining = deadline - time.time()
                reply = q.get(timeout=max(0.05, remaining))
            except (OSError, queue.Empty):
                with self._pend_lock:
                    self._pending.pop(seq, None)
                if time.time() >= deadline:
                    raise RPCError(f"rpc timeout for {payload.get('op')}")
                continue
            if reply is None:
                # connection was reset; manager may retry, but our ops are
                # idempotent on the manager side
                if time.time() >= deadline:
                    raise RPCError(f"rpc reset for {payload.get('op')}")
                continue
            if not reply.get("ok"):
                raise RPCError(f"manager rejected {payload.get('op')}: {reply.get('error')}")
            return reply


class Worker:
    def __init__(self, args: argparse.Namespace):
        self.instance_id = args.instance_id
        self.version = args.version
        self.token = args.token
        self.state_dir = args.state_dir
        self.role = args.role
        self.preset = get_preset(self.version)
        self.control_path = os.path.join(self.state_dir, f"ctrl-{self.instance_id}.sock")
        self.rpc_path = os.path.join(self.state_dir, "manager-rpc.sock")
        self.log_path = os.path.join(self.state_dir, f"worker-{self.instance_id}.log")
        self._logf = open(self.log_path, "a", buffering=1)

        self.draining = threading.Event()
        self.stopping = threading.Event()
        self._active_conns: set[str] = set()
        self._conn_lock = threading.Lock()
        self._hold_events: dict[str, threading.Event] = {}
        self._released: set[str] = set()
        self._hold_lock = threading.Lock()

        self.probe_sock: Optional[socket.socket] = None
        self.control_sock: Optional[socket.socket] = None
        # Background-job execution state.  Jobs are not tied to a client
        # TCP connection: this process computes and reports the result, and
        # the manager persists it.  ``_job_active`` prevents one process
        # from running the same attempt twice.
        self._job_lock = threading.Lock()
        self._job_active: set[tuple[str, int]] = set()
        self._job_done: set[tuple[str, int]] = set()

        hello = {
            "instance_id": self.instance_id,
            "version": self.version,
            "role": self.role,
            "token": self.token,
            "pid": os.getpid(),
            "start_time": proc_start_time(os.getpid()),
        }
        self.rpc = ManagerRPC(self.rpc_path, hello, self.log)

    # -- logging ----------------------------------------------------------
    def log(self, msg: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')}] pid={os.getpid()} {self.instance_id} {msg}\n"
        try:
            self._logf.write(line)
        except ValueError:
            pass

    # -- lifecycle --------------------------------------------------------
    def run(self) -> int:
        self.rpc.start()
        self._open_control()
        if self.role == "trial":
            self._open_probe()
        threading.Thread(target=self._accept_control, name="ctrl-accept", daemon=True).start()
        if self.probe_sock is not None:
            threading.Thread(target=self._accept_probe, name="probe-accept", daemon=True).start()
        # Only a real accepting worker executes background jobs.  The
        # poll re-reads durable state, so a lost control hint or a manager
        # restart costs latency, never a lost or duplicated attempt.
        if self.role == "active":
            self._ensure_job_loop()
        self.log(f"worker ready version={self.version} role={self.role}")
        try:
            while not self.stopping.is_set():
                time.sleep(0.2)
        except KeyboardInterrupt:
            pass
        return 0

    def _open_control(self) -> None:
        try:
            os.unlink(self.control_path)
        except FileNotFoundError:
            pass
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.bind(self.control_path)
        os.chmod(self.control_path, 0o600)
        s.listen(64)
        self.control_sock = s

    def _open_probe(self) -> None:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", 0))
        s.listen(32)
        self.probe_sock = s
        self.log(f"probe listener on 127.0.0.1:{s.getsockname()[1]}")

    @property
    def probe_port(self) -> Optional[int]:
        return self.probe_sock.getsockname()[1] if self.probe_sock is not None else None

    # -- control channel (manager -> worker) ------------------------------
    def _accept_control(self) -> None:
        while not self.stopping.is_set():
            try:
                conn, _ = self.control_sock.accept()
            except OSError:
                return
            threading.Thread(
                target=self._control_conn, args=(conn,), name="ctrl-conn", daemon=True
            ).start()

    def _control_conn(self, conn: socket.socket) -> None:
        try:
            while True:
                msg, fds = self._recv_with_fds(conn)
                if msg is None:
                    return
                self._handle_control(conn, msg, fds)
        except (OSError, ConnectionError, ValueError) as exc:
            self.log(f"control conn error: {exc}")
        finally:
            conn.close()

    @staticmethod
    def _recv_with_fds(conn: socket.socket):
        """Read one length-prefixed JSON message plus optional passed fds.

        Received SCM_RIGHTS descriptors are wrapped into socket objects
        immediately: the raw integer fds handed to Python by recvmsg() are
        auto-closed when the temporary message objects die, so keeping bare
        ints around would later raise EBADF.
        """
        from common import HDR
        head = b""
        while len(head) < HDR.size:
            chunk = conn.recv(HDR.size - len(head))
            if not chunk:
                if not head:
                    return None, []
                raise ConnectionError("short header")
            head += chunk
        (length,) = HDR.unpack(head)
        fds: list[int] = []
        chunks = []
        remaining = length
        while remaining:
            chunk, ancdata, _, _ = conn.recvmsg(
                min(remaining, 65536),
                socket.CMSG_SPACE(64 * 4),
                0,
            )
            if not chunk:
                raise ConnectionError("short payload")
            for cmsg_level, cmsg_type, cmsg_data in ancdata:
                if cmsg_level == socket.SOL_SOCKET and cmsg_type == socket.SCM_RIGHTS:
                    # SCM_RIGHTS stores fds in native byte order (one C int
                    # each); network byte order would corrupt the number.
                    fds.extend(
                        struct.unpack(
                            f"{len(cmsg_data) // 4}i", cmsg_data
                        )
                    )
            chunks.append(chunk)
            remaining -= len(chunk)
        # Take ownership of every received descriptor before this function
        # returns, otherwise CPython closes them with the ancillary buffer.
        owned = [socket.socket(fileno=fd) for fd in fds]
        return json.loads(b"".join(chunks).decode()), owned

    def _handle_control(self, conn: socket.socket, msg: dict, passed: list[socket.socket]) -> None:
        op = msg.get("op")
        # Every control command carries the per-instance secret token.
        if not secrets.compare_digest(str(msg.get("token", "")), self.token):
            for s in passed:
                s.close()
            self.log(f"control op {op!r} rejected: bad token")
            return
        if op == "ping":
            with self._conn_lock:
                active = len(self._active_conns)
            send_msg(conn, {
                "op": "pong",
                "instance_id": self.instance_id,
                "version": self.version,
                "pid": os.getpid(),
                "start_time": proc_start_time(os.getpid()),
                "probe_port": self.probe_port,
                "draining": self.draining.is_set(),
                "active_connections": active,
            })
        elif op == "new_conn":
            if not passed:
                self.log("new_conn without fd, ignored")
                return
            if self.stopping.is_set():
                passed[0].close()
                self.log("new_conn rejected while stopping")
                return
            # Draining workers do not reject here: the manager is the sole
            # router and may have accepted this connection a moment before
            # the drain command. Ownership is decided at accept() time and
            # remains ours for the whole lifetime of the connection.
            client = passed[0]
            conn_id = msg["conn_id"]
            peer = msg.get("peer", "?")
            self._spawn_conn(client.detach(), conn_id, peer, probe=False)
        elif op == "promote":
            self._promote()
        elif op == "drain":
            self._begin_drain()
        elif op == "release":
            self._release(msg["request_id"])
        elif op in ("quota_granted", "quota_cancelled"):
            # Pure hints: the waiting loop polls durable state anyway, so
            # losing one of these only adds latency.  Logged for clarity.
            self.log(f"{op} hint for {msg.get('request_ids')}")
        elif op == "job_taken":
            # Pure hint as well: the job loop polls for taken attempts.
            self.log(f"job_taken hint for {msg.get('job_ids')}")
        elif op == "shutdown":
            self.log("shutdown command received")
            self.stopping.set()
            if self.probe_sock is not None:
                try:
                    self.probe_sock.close()
                except OSError:
                    pass
            try:
                self.control_sock.close()
            except OSError:
                pass
            # Give in-flight reply writes a brief moment, then leave.  The
            # manager owns every durability decision already.
            time.sleep(0.2)
            os._exit(0)
        else:
            self.log(f"unknown control op {op!r}")

    def _promote(self) -> None:
        """Trial becomes the accepting version: retire its probe listener."""
        self.log("promoted to active; closing probe listener")
        if self.probe_sock is not None:
            try:
                self.probe_sock.close()
            except OSError:
                pass
            self.probe_sock = None
        self.role = "active"
        self._ensure_job_loop()

    def _begin_drain(self) -> None:
        if self.draining.is_set():
            return
        self.draining.set()
        self.log("draining: no new connections will be accepted")
        if self.probe_sock is not None:
            try:
                self.probe_sock.close()
            except OSError:
                pass
            self.probe_sock = None
        self._maybe_exit_after_drain()

    def _release(self, request_id: str) -> None:
        with self._hold_lock:
            ev = self._hold_events.get(request_id)
            self._released.add(request_id)
        self.log(f"release request {request_id}")
        if ev is not None:
            ev.set()

    # -- probe listener ---------------------------------------------------
    def _accept_probe(self) -> None:
        while not self.stopping.is_set() and self.probe_sock is not None:
            try:
                fd_sock, addr = self.probe_sock.accept()
            except OSError:
                return
            conn_id = f"probe-{uuid.uuid4().hex[:12]}"
            self._spawn_conn(fd_sock.detach(), conn_id, f"{addr[0]}:{addr[1]}", probe=True)

    # -- background jobs ---------------------------------------------------
    def _ensure_job_loop(self) -> None:
        with self._job_lock:
            if getattr(self, "_job_loop_started", False):
                return
            self._job_loop_started = True
        threading.Thread(target=self._job_loop, name="job-loop", daemon=True).start()

    def _job_loop(self) -> None:
        """Poll for attempts taken by this process and execute each once."""
        while not self.stopping.is_set():
            try:
                reply = self.rpc.call({"op": "job_take"})
            except RPCError as exc:
                if self.stopping.is_set():
                    return
                self.log(f"job_take retry: {exc}")
                time.sleep(0.1)
                continue
            for job in reply.get("jobs") or []:
                key = (str(job["id"]), int(job["attempt_no"]))
                with self._job_lock:
                    if key in self._job_active or key in self._job_done:
                        continue
                    self._job_active.add(key)
                threading.Thread(
                    target=self._run_job,
                    args=(job, key),
                    name=f"job-{job['id'][:12]}-{key[1]}",
                    daemon=True,
                ).start()
            time.sleep(0.05)

    def _run_job(self, job: dict, key: tuple[str, int]) -> None:
        """Perform real business work for one attempt and report it.

        The result is computed once; reporting is retried until the
        manager durably applies it.  If the manager already has a result
        (e.g. this report was lost and the job requeued later), the stale
        report is simply not applied -- it can never overwrite a result.
        """
        job_id, attempt_no = key
        content = str(job["content"])
        try:
            delay = self.preset.base_delay
            if content.startswith(self.preset.slow_prefix):
                delay = self.preset.slow_delay
            time.sleep(delay)
            result = f"{self.version}:{content.upper()}"
            self.log(f"job {job_id} attempt {attempt_no} computed")
            while not self.stopping.is_set():
                try:
                    reply = self.rpc.call({
                        "op": "job_result",
                        "job_id": job_id,
                        "attempt_no": attempt_no,
                        "result": result,
                    })
                except RPCError as exc:
                    self.log(f"job_result retry for {job_id}: {exc}")
                    time.sleep(0.1)
                    continue
                self.log(
                    f"job {job_id} attempt {attempt_no} report applied="
                    f"{reply.get('applied')} status={reply.get('status')}"
                )
                break
        except Exception as exc:  # never let one job kill the loop
            self.log(f"job {job_id} attempt {attempt_no} failed locally: {exc!r}")
        finally:
            with self._job_lock:
                self._job_active.discard(key)
                self._job_done.add(key)
            self._maybe_exit_after_drain()

    # -- connection handling ----------------------------------------------
    def _spawn_conn(self, fd: int, conn_id: str, peer: str, probe: bool) -> None:
        with self._conn_lock:
            self._active_conns.add(conn_id)
        t = threading.Thread(
            target=self._serve_conn,
            args=(fd, conn_id, peer, probe),
            name=f"conn-{conn_id[:8]}",
            daemon=True,
        )
        t.start()

    def _serve_conn(self, fd: int, conn_id: str, peer: str, probe: bool) -> None:
        sock = socket.socket(fileno=fd)
        self.log(f"connection {conn_id} accepted (probe={probe}) peer={peer}")
        try:
            reader = sock.makefile("rb")
            while True:
                line = reader.readline()
                if not line:
                    break
                try:
                    msg = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._write_line(sock, {"error": "malformed json line"})
                    continue
                kind = msg.get("type")
                if kind == "ack":
                    self._handle_ack(sock, msg)
                elif "id" in msg and "content" in msg:
                    self._handle_request(sock, conn_id, msg, probe)
                else:
                    self._write_line(sock, {"error": "expected request or ack"})
        except (OSError, ConnectionError, RPCError) as exc:
            self.log(f"connection {conn_id} ended with error: {exc}")
        finally:
            try:
                sock.close()
            except OSError:
                pass
            try:
                self.rpc.call({"op": "conn_closed", "conn_id": conn_id})
            except RPCError as exc:
                # Shutdown may refuse this; connection state is cosmetic
                # bookkeeping, never a reason to fail a request.
                self.log(f"conn_closed rpc failed for {conn_id}: {exc}")
            with self._conn_lock:
                self._active_conns.discard(conn_id)
            self.log(f"connection {conn_id} closed")
            self._maybe_exit_after_drain()

    def _handle_request(self, sock: socket.socket, conn_id: str, msg: dict, probe: bool) -> None:
        req_id = str(msg["id"])
        content = str(msg["content"])
        group = msg.get("group")
        # 1) durable registration BEFORE any work starts.  The manager
        #    replies whether this request is held for test inspection, and
        #    (when the shared quota is enabled) which group it belongs to
        #    and whether it has to wait for an execution grant.
        reply = self.rpc.call({
            "op": "register_request",
            "request_id": req_id,
            "conn_id": conn_id,
            "content": content,
            "probe": probe,
            "group": group,
        })
        if reply.get("rejected") == "unknown_group":
            # Explicit, non-durable rejection: the client learns why and
            # nothing is executed or recorded.
            self._write_line(sock, {
                "type": "error",
                "id": req_id,
                "error": "unknown_group",
                "group": reply.get("group"),
            })
            return
        quota = reply.get("quota") or {}
        quota_active = bool(quota.get("active"))
        if quota_active:
            # 2) wait for execution eligibility (global *and* group slot).
            verdict = self._await_execution(sock, conn_id, req_id)
            if verdict in ("cancelled", "terminated", "closed"):
                return
        elif reply.get("held"):
            self._hold_for_test(req_id)
        # 3) actual business work inside this independent process.
        delay = self.preset.base_delay
        if content.startswith(self.preset.slow_prefix):
            delay = self.preset.slow_delay
        time.sleep(delay)
        result = f"{self.version}:{content.upper()}"
        # 4) record completion (which returns the execution slot), then
        #    write the reply on the real socket.
        try:
            self.rpc.call({"op": "request_completed", "request_id": req_id, "probe": probe})
        except RPCError as exc:
            self.log(f"completion rpc failed for {req_id}: {exc}")
        reply_obj = {"id": req_id, "version": self.version, "result": result}
        if quota_active:
            # Only quota-enabled deployments add the field, so the reply
            # shape stays byte-for-byte compatible when the feature is off.
            reply_obj["group"] = quota.get("group")
        self._write_line(sock, reply_obj)

    def _hold_for_test(self, req_id: str) -> None:
        with self._hold_lock:
            already = req_id in self._released
            ev = None if already else threading.Event()
            if ev is not None:
                self._hold_events[req_id] = ev
        if ev is not None:
            self.log(f"request {req_id} paused awaiting test release")
            ev.wait()
            with self._hold_lock:
                self._hold_events.pop(req_id, None)

    def _await_execution(self, sock: socket.socket, conn_id: str, req_id: str) -> str:
        """Block until the manager durably grants execution, cancels, etc.

        Polling the manager is deliberate: durable state is the single
        source of truth, so a poll missed during a manager restart merely
        costs latency.  When a grant is durable *and* a test pause is
        registered, the worker calls ``quota_before_exec`` once more and
        holds there -- the request is then provably "granted, not yet
        started", which is where tests freeze it.
        """
        while True:
            if self.stopping.is_set():
                return "closed"
            try:
                state = self.rpc.call({
                    "op": "quota_wait", "request_id": req_id, "conn_id": conn_id,
                })
            except RPCError as exc:
                # A manager restart/shutdown can reject one poll while its
                # database is closing.  That is not a durable answer: keep
                # waiting and let the reconnect deliver the real state.
                if self.stopping.is_set():
                    return "closed"
                self.log(f"quota_wait retry for {req_id}: {exc}")
                time.sleep(0.1)
                continue
            if state.get("terminated"):
                self._write_line(sock, {
                    "type": "error", "id": req_id, "error": "worker_died",
                })
                return "terminated"
            if state.get("cancelled"):
                self._write_line(sock, {
                    "type": "cancelled", "id": req_id,
                    "cancelled": True, "reason": "cancelled_while_waiting",
                })
                return "cancelled"
            if state.get("completed"):
                # Defensive: only reachable if an idempotent registration
                # retry observes an already-recorded completion.  Never
                # execute business work a second time.
                return "closed"
            if state.get("quota_state") == "granted":
                if state.get("paused"):
                    # Final checkpoint: still granted, still no work done.
                    try:
                        chk = self.rpc.call({
                            "op": "quota_before_exec", "request_id": req_id,
                        })
                    except RPCError as exc:
                        self.log(f"quota_before_exec retry for {req_id}: {exc}")
                        time.sleep(0.1)
                        continue
                    if chk.get("cancelled"):
                        self._write_line(sock, {
                            "type": "cancelled", "id": req_id,
                            "cancelled": True, "reason": "cancelled_while_waiting",
                        })
                        return "cancelled"
                    if not chk.get("go"):
                        self._hold_for_test(req_id)
                return "granted"
            time.sleep(0.02)

    def _handle_ack(self, sock: socket.socket, msg: dict) -> None:
        req_id = str(msg.get("id", ""))
        if not req_id:
            self._write_line(sock, {"type": "ack", "error": "missing id"})
            return
        # The ACK is only "confirmed" once the manager has durably written
        # it.  Socket writes or worker completion never count as ACKs.
        reply = self.rpc.call({"op": "ack", "request_id": req_id})
        self._write_line(sock, {
            "type": "ack",
            "id": req_id,
            "acked": True,
            "duplicate": bool(reply.get("duplicate")),
            "existed": bool(reply.get("existed")),
        })

    @staticmethod
    def _write_line(sock: socket.socket, obj: dict) -> None:
        sock.sendall((json.dumps(obj, separators=(",", ":")) + "\n").encode())

    def _maybe_exit_after_drain(self) -> None:
        # Auto-exit is driven by the real work count reaching zero (open
        # connections plus attempts this process has taken and not yet
        # finished), never by a fixed sleep.
        if not self.draining.is_set() or self.stopping.is_set():
            return
        with self._conn_lock:
            remaining = set(self._active_conns)
        with self._job_lock:
            jobs = set(self._job_active)
        if remaining or jobs:
            self.log(
                f"drain progress: {len(remaining)} connection(s), "
                f"{len(jobs)} job attempt(s) still held"
            )
            return
        self.log("all connections and job attempts finished; exiting after drain")
        self.stopping.set()
        try:
            self.control_sock.close()
        except OSError:
            pass
        os._exit(0)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--instance-id", required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--token", required=True)
    p.add_argument("--state-dir", required=True)
    p.add_argument("--role", choices=["active", "trial"], required=True)
    args = p.parse_args()
    worker = Worker(args)
    return worker.run()


if __name__ == "__main__":
    raise SystemExit(main())
