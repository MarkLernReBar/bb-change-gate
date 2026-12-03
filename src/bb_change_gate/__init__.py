"""Zero-LLM hash-based change gate for durable agent inputs."""

from __future__ import annotations

from .gate import (
    ACTIVE_STATES,
    GateDecision,
    GateError,
    fingerprint,
    read_state,
    reset_gate,
    run_gate,
    write_state,
)

__all__ = [
    "ACTIVE_STATES",
    "GateDecision",
    "GateError",
    "fingerprint",
    "read_state",
    "reset_gate",
    "run_gate",
    "write_state",
]
