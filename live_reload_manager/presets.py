"""Preset worker versions.

Only versions declared here can ever be published/rolled back.  There is
no upload-code endpoint: a "version" is a named, audited behavior profile
handled by the built-in worker program, not arbitrary user code.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Preset:
    version: str
    # Simulated work duration applied to ordinary requests (seconds).
    base_delay: float
    # Prefix that selects a long-running request (drainage demonstration).
    slow_prefix: str
    # Duration of a slow request (seconds).
    slow_delay: float
    description: str


PRESETS: dict[str, Preset] = {
    "v1": Preset(
        version="v1",
        base_delay=0.05,
        slow_prefix="slow:",
        slow_delay=2.0,
        description="first generation preset; echo-style handler",
    ),
    "v2": Preset(
        version="v2",
        base_delay=0.02,
        slow_prefix="slow:",
        slow_delay=2.0,
        description="second generation preset; faster handler, same wire protocol",
    ),
    "v3": Preset(
        version="v3",
        base_delay=0.01,
        slow_prefix="slow:",
        slow_delay=1.5,
        description="third generation preset",
    ),
}


def get_preset(version: str) -> Preset:
    try:
        return PRESETS[version]
    except KeyError:
        raise KeyError(f"unknown preset version {version!r}; allowed: {sorted(PRESETS)}")
