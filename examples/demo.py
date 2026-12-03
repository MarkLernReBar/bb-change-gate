#!/usr/bin/env python3
"""End-to-end runnable proof for bb-change-gate."""
from __future__ import annotations

import tempfile
from pathlib import Path

from bb_change_gate import run_gate


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        state_path = Path(tmp) / "gate-state.json"
        statuses: dict[str, str] = {}
        spawns: list[str] = []

        def spawn(gate: str, digest: str) -> str:
            run_id = f"run_{len(spawns) + 1}"
            spawns.append(run_id)
            statuses[run_id] = "active"
            return run_id

        def status(run_id: str) -> str:
            return statuses[run_id]

        v1 = {"tickets": [{"id": "T-1", "status": "open"}]}
        v2 = {"tickets": [{"id": "T-1", "status": "open"}, {"id": "T-2", "status": "open"}]}

        d1 = run_gate("triage", v1, state_path, spawn, status)
        d2 = run_gate("triage", v1, state_path, spawn, status)
        d3 = run_gate("triage", v2, state_path, spawn, status)  # coalesces while run_1 active
        statuses["run_1"] = "idle"
        d4 = run_gate("triage", v2, state_path, spawn, status)  # spawns for v2
        statuses["run_2"] = "idle"
        d5 = run_gate("triage", v2, state_path, spawn, status)  # skips unchanged v2

        print("Tick 1 (new inputs):      ", d1.decision, d1.run_id)
        print("Tick 2 (active, same):    ", d2.decision, d2.run_id)
        print("Tick 3 (active, changed): ", d3.decision, d3.run_id)
        print("Tick 4 (idle -> changed): ", d4.decision, d4.run_id)
        print("Tick 5 (idle, unchanged): ", d5.decision)
        assert [d1.decision, d2.decision, d3.decision, d4.decision, d5.decision] == [
            "spawn",
            "active",
            "coalesce",
            "spawn",
            "skip",
        ]
        assert len(spawns) == 2
        print("PASS: 5 ticks produced exactly 2 agent spawns.")


if __name__ == "__main__":
    main()
