"""Shared primitives for the manager service and the worker processes.

Only Python standard library is used here, so worker processes can import
this module even when launched with ``python -I`` (isolated mode).
"""
from __future__ import annotations

import json
import os
import struct
from typing import Any, Optional

# ---- wire framing -------------------------------------------------------
# Both the newline-JSON business protocol and the internal RPC use the same
# 4-byte big-endian length prefix helpers for control traffic.  Business
# traffic on passed connections uses newline-delimited JSON.

HDR = struct.Struct(">I")
MAX_MSG = 16 * 1024 * 1024


def frame(obj: Any) -> bytes:
    payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_MSG:
        raise ValueError("message too large")
    return HDR.pack(len(payload)) + payload


def send_msg(sock, obj: Any) -> None:
    sock.sendall(frame(obj))


def recv_exact(sock, n: int) -> Optional[bytes]:
    """Read exactly n bytes; return None on clean EOF before any byte."""
    chunks = []
    remaining = n
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            if not chunks and remaining == n:
                return None
            raise ConnectionError("short read")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_msg(sock) -> Optional[dict]:
    head = recv_exact(sock, HDR.size)
    if head is None:
        return None
    (length,) = HDR.unpack(head)
    if length > MAX_MSG:
        raise ValueError("frame too large")
    payload = recv_exact(sock, length)
    if payload is None:
        raise ConnectionError("EOF inside frame")
    return json.loads(payload.decode("utf-8"))


# ---- runtime paths ------------------------------------------------------


def proc_start_time(pid: int) -> Optional[float]:
    """Return the kernel start time (seconds since boot) of a pid.

    Combined with the pid this is a stable identity that survives PID
    recycling: a recycled pid gets a different start time.  Returns None
    when the process does not exist anymore.
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            data = fh.read()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None
    try:
        # comm may contain spaces/parens, split on the last ')'.
        rest = data[data.rfind(b")") + 2:].split()
        start_ticks = int(rest[19])  # field 22 (starttime), index 19 after comm
        return start_ticks / os.sysconf("SC_CLK_TCK")
    except (IndexError, ValueError):
        return None
