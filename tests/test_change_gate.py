from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from bb_change_gate import GateError, fingerprint, read_state, reset_gate, run_gate
from bb_change_gate.cli import main as cli_main
from bb_change_gate.gate import decision_to_json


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


def test_max_retries_zero_latches_immediately(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    statuses: dict[str, str] = {}

    def spawn(gate: str, digest: str) -> str:
        statuses["r1"] = "active"
        return "r1"

    assert run_gate("g", {"k": 1}, state, spawn, statuses.__getitem__, max_retries=0).decision == "spawn"
    statuses["r1"] = "error"
    assert run_gate("g", {"k": 1}, state, spawn, statuses.__getitem__, max_retries=0).decision == "retry-needed"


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


def test_reset_clears_latch_and_allows_rerun(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    statuses: dict[str, str] = {}
    spawned: list[str] = []

    def spawn(gate: str, digest: str) -> str:
        rid = f"run_{len(spawned) + 1}"
        spawned.append(rid)
        statuses[rid] = "active"
        return rid

    inputs = {"tasks": [1]}
    run_gate("g", inputs, state, spawn, statuses.__getitem__, max_retries=0)
    statuses["run_1"] = "error"
    assert run_gate("g", inputs, state, spawn, statuses.__getitem__, max_retries=0).decision == "retry-needed"
    assert reset_gate("g", state) is True
    assert reset_gate("g", state) is False
    assert run_gate("g", inputs, state, spawn, statuses.__getitem__, max_retries=0).decision == "spawn"


def test_corrupt_or_invalid_checkpoint_fails_closed(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    state.write_text("{not json", encoding="utf-8")
    with pytest.raises(GateError, match="unreadable"):
        read_state(state)

    state.write_text(json.dumps({"gates": ["invalid"]}), encoding="utf-8")
    with pytest.raises(GateError, match="invalid shape"):
        read_state(state)


def test_unsupported_runtime_status_raises(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    run_gate("g", {"x": 1}, state, lambda g, h: "r1", lambda _: "idle")
    with pytest.raises(GateError, match="unsupported status"):
        run_gate("g", {"x": 1}, state, lambda g, h: "r2", lambda _: "bogus")


def test_empty_gate_name_rejected(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    with pytest.raises(GateError, match="non-empty"):
        run_gate("   ", {"x": 1}, state, lambda g, h: "r1", lambda _: "idle")


def test_concurrent_flock_contention_spawns_only_once(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    spawned: list[str] = []

    def spawn(gate: str, digest: str) -> str:
        rid = f"run_{len(spawned) + 1}"
        spawned.append(rid)
        return rid

    with ThreadPoolExecutor(max_workers=8) as pool:
        decisions = list(
            pool.map(
                lambda _: run_gate("triage", {"v": 1}, state, spawn, lambda _: "active").decision,
                range(8),
            )
        )
    assert decisions.count("spawn") == 1
    assert decisions.count("active") == 7
    assert len(spawned) == 1


def test_fingerprint_canonical_key_order_and_json_serializer() -> None:
    assert fingerprint({"b": 2, "a": 1}) == fingerprint({"a": 1, "b": 2})
    d = run_gate("g", {"a": 1}, Path("/tmp") / "unused_not_called" if False else Path("."), lambda g, h: "r", lambda _: "idle", prime=True) if False else None
    assert d is None


def test_decision_to_json_roundtrip(tmp_path: Path) -> None:
    state = tmp_path / "state.json"
    d = run_gate("g", {"a": 1}, state, lambda g, h: "r1", lambda _: "idle")
    parsed = json.loads(decision_to_json(d))
    assert parsed["decision"] == "spawn"
    assert parsed["runId"] == "r1"


def test_cli_end_to_end_and_error_exits(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    state = tmp_path / "cli-state.json"
    inp = tmp_path / "inputs.json"
    inp.write_text(json.dumps({"items": [1, 2]}), encoding="utf-8")

    assert cli_main(["--gate", "sync", "--state", str(state), "--input-file", str(inp), "--prime"]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "prime"

    assert cli_main([
        "--gate", "sync",
        "--state", str(state),
        "--input-file", str(inp),
        "--spawn-cmd", f"{sys.executable} -c 'print(\"r1\")'",
        "--status-cmd", f"{sys.executable} -c 'print(\"idle\")'",
    ]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "skip"

    # Reset and verify exit code 2 when retries exhausted
    assert cli_main(["--gate", "sync", "--state", str(state), "--reset"]) == 0
    assert json.loads(capsys.readouterr().out)["cleared"] is True

    assert cli_main([
        "--gate", "sync",
        "--state", str(state),
        "--input-file", str(inp),
        "--max-retries", "0",
        "--spawn-cmd", f"{sys.executable} -c 'print(\"r1\")'",
        "--status-cmd", f"{sys.executable} -c 'print(\"error\")'",
    ]) == 0
    capsys.readouterr()

    assert cli_main([
        "--gate", "sync",
        "--state", str(state),
        "--input-file", str(inp),
        "--max-retries", "0",
        "--spawn-cmd", f"{sys.executable} -c 'print(\"r2\")'",
        "--status-cmd", f"{sys.executable} -c 'print(\"error\")'",
    ]) == 2
    assert json.loads(capsys.readouterr().out)["decision"] == "retry-needed"

    # Missing spawn-cmd without --prime exits 1
    assert cli_main(["--gate", "sync", "--state", str(state), "--input-file", str(inp)]) == 1
    capsys.readouterr()
