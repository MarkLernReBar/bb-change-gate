from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from bb_change_gate import GateError, fingerprint, read_state, run_gate
from bb_change_gate.cli import main as cli_main


def test_unchanged_input_skips_second_spawn(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    statuses: dict[str, str] = {}
    spawned: list[str] = []

    def spawn(gate: str, digest: str) -> str:
        rid = f"run_{len(spawned) + 1}"
        spawned.append(rid)
        statuses[rid] = "active"
        return rid

    inputs = {"tasks": [{"key": "ENG-1", "status": "todo"}]}
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "spawn"
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "active"
    statuses["run_1"] = "idle"
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "skip"
    assert spawned == ["run_1"]


def test_changed_input_coalesces_until_idle(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    statuses: dict[str, str] = {}
    spawned: list[str] = []

    def spawn(gate: str, digest: str) -> str:
        rid = f"run_{len(spawned) + 1}"
        spawned.append(rid)
        statuses[rid] = "active"
        return rid

    first = {"tasks": [{"key": "ENG-1", "status": "todo"}]}
    second = {"tasks": [{"key": "ENG-1", "status": "in_review"}]}

    assert run_gate("flow", first, state, spawn, statuses.__getitem__).decision == "spawn"
    assert run_gate("flow", second, state, spawn, statuses.__getitem__).decision == "coalesce"
    assert spawned == ["run_1"]

    statuses["run_1"] = "idle"
    assert run_gate("flow", second, state, spawn, statuses.__getitem__).decision == "spawn"
    assert spawned == ["run_1", "run_2"]


def test_failed_spawn_does_not_advance_checkpoint(tmp_path: Path) -> None:
    state = tmp_path / "state.json"

    def fail(_gate: str, _digest: str) -> str:
        raise GateError("provider unavailable")

    with pytest.raises(GateError):
        run_gate("flow", {"a": 1}, state, fail, lambda _: "idle")
    assert read_state(state)["gates"] == {}


def test_error_retries_once_then_latches_retry_needed(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    statuses: dict[str, str] = {}
    spawned: list[str] = []

    def spawn(gate: str, digest: str) -> str:
        rid = f"run_{len(spawned) + 1}"
        spawned.append(rid)
        statuses[rid] = "active"
        return rid

    inputs = {"tasks": [{"key": "ENG-1"}]}
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "spawn"
    statuses["run_1"] = "error"
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "retry"
    statuses["run_2"] = "error"
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "retry-needed"
    assert run_gate("flow", inputs, state, spawn, statuses.__getitem__).decision == "retry-needed"
    assert spawned == ["run_1", "run_2"]

    # New inputs clear the failure latch and spawn again
    assert run_gate("flow", {"tasks": [{"key": "ENG-2"}]}, state, spawn, statuses.__getitem__).decision == "spawn"
    assert spawned == ["run_1", "run_2", "run_3"]


def test_prime_records_processed_fingerprint_without_spawning(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    spawned: list[str] = []
    d = run_gate(
        "triage",
        {"items": []},
        state,
        lambda g, h: spawned.append(g) or "run_1",
        lambda _: "idle",
        prime=True,
    )
    assert d.decision == "prime"
    assert spawned == []
    assert run_gate(
        "triage",
        {"items": []},
        state,
        lambda g, h: spawned.append(g) or "run_1",
        lambda _: "idle",
    ).decision == "skip"


def test_fingerprint_canonical_key_order() -> None:
    assert fingerprint({"b": 2, "a": 1}) == fingerprint({"a": 1, "b": 2})


def test_cli_end_to_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    state = tmp_path / "cli-state.json"
    inp = tmp_path / "inputs.json"
    inp.write_text(json.dumps({"items": [1, 2]}), encoding="utf-8")

    rc1 = cli_main(["--gate", "sync", "--state", str(state), "--input-file", str(inp), "--prime"])
    assert rc1 == 0
    out1 = json.loads(capsys.readouterr().out)
    assert out1["decision"] == "prime"

    rc2 = cli_main([
        "--gate", "sync",
        "--state", str(state),
        "--input-file", str(inp),
        "--spawn-cmd", f"{sys.executable} -c 'print(\"r1\")'",
        "--status-cmd", f"{sys.executable} -c 'print(\"idle\")'",
    ])
    assert rc2 == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["decision"] == "skip"
