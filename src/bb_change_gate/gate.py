"""Core hash-gated state machine with file locking and atomic checkpoints."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

ACTIVE_STATES = frozenset({"pending", "starting", "active", "stopping"})

DecisionKind = Literal[
    "spawn",
    "active",
    "coalesce",
    "skip",
    "retry",
    "retry-needed",
    "prime",
]


class GateError(RuntimeError):
    """Raised when inputs, checkpoints, or runner callbacks fail."""


@dataclass(frozen=True, slots=True)
class GateDecision:
    gate: str
    decision: DecisionKind
    fingerprint: str
    run_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "gate": self.gate,
            "decision": self.decision,
            "fingerprint": self.fingerprint,
        }
        if self.run_id is not None:
            payload["runId"] = self.run_id
        return payload


def fingerprint(value: Any) -> str:
    """Compute a deterministic SHA-256 digest over canonical JSON."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return hashlib.sha256(encoded).hexdigest()


def read_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": 2, "gates": {}}
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise GateError(f"checkpoint unreadable: {path}") from exc
    if not isinstance(state, dict) or not isinstance(state.get("gates", {}), dict):
        raise GateError(f"checkpoint has invalid shape: {path}")
    state.setdefault("version", 2)
    state.setdefault("gates", {})
    return state


def write_state(path: Path, state: dict[str, Any]) -> None:
    """Atomically write checkpoint JSON using mkstemp + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent, text=True)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as temp_file:
            json.dump(state, temp_file, indent=2, sort_keys=True)
            temp_file.write("\n")
            temp_file.flush()
            os.fsync(temp_file.fileno())
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def run_gate(
    gate: str,
    inputs: Any,
    state_path: Path,
    spawn: Callable[[str, str], str],
    status: Callable[[str], str],
    *,
    prime: bool = False,
    max_retries: int = 1,
    active_states: frozenset[str] = ACTIVE_STATES,
) -> GateDecision:
    """Evaluate a named gate against durable inputs and an atomic checkpoint.

    State transitions:
    - If a run is still active: return ``active`` (unchanged inputs) or ``coalesce``
      (inputs changed while running; waits for current run to settle).
    - If the previous run finished ``idle``: record ``processedFingerprint`` and
      return ``skip`` if inputs still match, otherwise ``spawn``.
    - If the previous run finished ``error`` on the same fingerprint: retry up to
      ``max_retries`` times (returning ``retry``), then latch ``retry-needed`` so
      repeated cron ticks do not burn tokens on a deterministic failure.
    - If inputs changed after an error, clear the failure latch and spawn fresh.
    """
    if not gate.strip():
        raise GateError("gate name must be non-empty")

    digest = fingerprint(inputs)
    lock_path = state_path.with_suffix(state_path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    with lock_path.open("a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        state = read_state(state_path)
        checkpoint: dict[str, Any] = state["gates"].get(gate, {})
        running = checkpoint.get("running")
        now = _utc_now()

        if running:
            run_id = str(running["runId"])
            runtime = status(run_id)
            if runtime in active_states:
                if digest != running["fingerprint"]:
                    checkpoint["pendingFingerprint"] = digest
                checkpoint["checkedAt"] = now
                state["gates"][gate] = checkpoint
                write_state(state_path, state)
                return GateDecision(
                    gate=gate,
                    decision="coalesce" if digest != running["fingerprint"] else "active",
                    fingerprint=digest,
                    run_id=run_id,
                )
            if runtime == "idle":
                checkpoint["processedFingerprint"] = running["fingerprint"]
                checkpoint.pop("running", None)
                checkpoint.pop("failure", None)
            elif runtime == "error":
                retries_used = int(running.get("retryCount", 0))
                if digest != running["fingerprint"]:
                    checkpoint.pop("running", None)
                    checkpoint.pop("failure", None)
                elif retries_used < max_retries:
                    new_run_id = spawn(gate, digest)
                    checkpoint["running"] = {
                        "runId": new_run_id,
                        "fingerprint": digest,
                        "spawnedAt": now,
                        "retryCount": retries_used + 1,
                    }
                    checkpoint.pop("pendingFingerprint", None)
                    checkpoint["checkedAt"] = now
                    state["gates"][gate] = checkpoint
                    write_state(state_path, state)
                    return GateDecision(
                        gate=gate,
                        decision="retry",
                        fingerprint=digest,
                        run_id=new_run_id,
                    )
                else:
                    checkpoint.pop("running", None)
                    checkpoint["failure"] = {
                        "fingerprint": digest,
                        "runId": run_id,
                        "observedAt": now,
                    }
            else:
                raise GateError(f"run {run_id} returned unsupported status: {runtime!r}")

        if checkpoint.get("failure", {}).get("fingerprint") == digest:
            checkpoint["checkedAt"] = now
            state["gates"][gate] = checkpoint
            write_state(state_path, state)
            return GateDecision(
                gate=gate,
                decision="retry-needed",
                fingerprint=digest,
                run_id=str(checkpoint["failure"]["runId"]),
            )

        if checkpoint.get("processedFingerprint") == digest:
            checkpoint.pop("pendingFingerprint", None)
            checkpoint["checkedAt"] = now
            state["gates"][gate] = checkpoint
            write_state(state_path, state)
            return GateDecision(gate=gate, decision="skip", fingerprint=digest)

        if prime:
            checkpoint["processedFingerprint"] = digest
            checkpoint["checkedAt"] = now
            checkpoint.pop("failure", None)
            checkpoint.pop("pendingFingerprint", None)
            state["gates"][gate] = checkpoint
            state["updatedAt"] = now
            write_state(state_path, state)
            return GateDecision(gate=gate, decision="prime", fingerprint=digest)

        new_run_id = spawn(gate, digest)
        checkpoint["checkedAt"] = now
        checkpoint.pop("failure", None)
        checkpoint.pop("pendingFingerprint", None)
        checkpoint["running"] = {
            "runId": new_run_id,
            "fingerprint": digest,
            "spawnedAt": now,
            "retryCount": 0,
        }
        state["gates"][gate] = checkpoint
        state["updatedAt"] = now
        write_state(state_path, state)
        return GateDecision(
            gate=gate,
            decision="spawn",
            fingerprint=digest,
            run_id=new_run_id,
        )


def reset_gate(gate: str, state_path: Path) -> bool:
    """Clear a gate's stored checkpoint (processed fingerprint, running state, or failure latch).

    Returns ``True`` if an entry existed and was removed, ``False`` otherwise.
    """
    if not gate.strip():
        raise GateError("gate name must be non-empty")
    lock_path = state_path.with_suffix(state_path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        state = read_state(state_path)
        existed = gate in state["gates"]
        if existed:
            state["gates"].pop(gate, None)
            state["updatedAt"] = _utc_now()
            write_state(state_path, state)
        return existed


def decision_to_json(decision: GateDecision) -> str:
    return json.dumps(asdict(decision) | decision.to_dict(), sort_keys=True)
