from __future__ import annotations

import fcntl
import io
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from bb_change_gate import (
    ACTIVE_STATES,
    GateError,
    fingerprint,
    read_state,
    reset_gate,
    run_gate,
    write_state,
)
from bb_change_gate.cli import load_inputs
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


def test_fingerprint_canonical_key_order_and_nested_determinism() -> None:
    assert fingerprint({"b": 2, "a": 1}) == fingerprint({"a": 1, "b": 2})
    assert fingerprint({"outer": [{"y": 2, "x": 1}]}) == fingerprint({"outer": [{"x": 1, "y": 2}]})
    assert fingerprint({"a": 1}) != fingerprint({"a": "1"})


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


def test_cross_process_flock_blocks_until_holder_releases(tmp_path: Path) -> None:
    state = tmp_path / "proc-state.json"
    lock_path = state.with_suffix(state.suffix + ".lock")
    lock_path.write_text("", encoding="utf-8")

    started = threading.Event()
    acquired_at: list[float] = []
    released_at: list[float] = []

    with lock_path.open("a+", encoding="utf-8") as holder:
        fcntl.flock(holder, fcntl.LOCK_EX)

        def worker() -> None:
            started.set()
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
            inp = tmp_path / "p.json"
            inp.write_text('{"n":1}', encoding="utf-8")
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "bb_change_gate.cli",
                    "--gate",
                    "proc",
                    "--state",
                    str(state),
                    "--input-file",
                    str(inp),
                    "--prime",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            assert json.loads(proc.stdout)["decision"] == "prime"
            acquired_at.append(time.monotonic())

        thread = threading.Thread(target=worker)
        thread.start()
        assert started.wait(timeout=5)
        time.sleep(0.15)
        released_at.append(time.monotonic())
        fcntl.flock(holder, fcntl.LOCK_UN)

    thread.join(timeout=10)
    assert len(acquired_at) == 1
    assert acquired_at[0] >= released_at[0]


def test_multiple_gates_share_state_file_without_interference(tmp_path: Path) -> None:
    state = tmp_path / "shared.json"
    statuses: dict[str, str] = {}

    def spawn(gate: str, _digest: str) -> str:
        rid = f"{gate}_run"
        statuses[rid] = "active"
        return rid

    assert run_gate("alpha", {"v": 1}, state, spawn, statuses.__getitem__).decision == "spawn"
    assert run_gate("beta", {"v": 1}, state, spawn, statuses.__getitem__).decision == "spawn"

    statuses["alpha_run"] = "idle"
    assert run_gate("alpha", {"v": 1}, state, spawn, statuses.__getitem__).decision == "skip"
    assert run_gate("beta", {"v": 1}, state, spawn, statuses.__getitem__).decision == "active"

    assert reset_gate("alpha", state) is True
    saved = read_state(state)["gates"]
    assert "alpha" not in saved
    assert saved["beta"]["running"]["runId"] == "beta_run"


def test_multiple_mid_run_mutations_coalesce_to_latest_fingerprint(tmp_path: Path) -> None:
    state = tmp_path / "coalesce.json"
    statuses: dict[str, str] = {}
    spawned_digests: list[str] = []

    def spawn(_gate: str, digest: str) -> str:
        rid = f"r_{len(spawned_digests) + 1}"
        spawned_digests.append(digest)
        statuses[rid] = "active"
        return rid

    v1, v2, v3 = {"step": 1}, {"step": 2}, {"step": 3}
    assert run_gate("sync", v1, state, spawn, statuses.__getitem__).decision == "spawn"
    assert run_gate("sync", v2, state, spawn, statuses.__getitem__).decision == "coalesce"
    assert run_gate("sync", v3, state, spawn, statuses.__getitem__).decision == "coalesce"

    checkpoint = read_state(state)["gates"]["sync"]
    assert checkpoint["pendingFingerprint"] == fingerprint(v3)

    statuses["r_1"] = "idle"
    d = run_gate("sync", v3, state, spawn, statuses.__getitem__)
    assert d.decision == "spawn"
    assert d.fingerprint == fingerprint(v3)
    assert spawned_digests == [fingerprint(v1), fingerprint(v3)]
    assert "pendingFingerprint" not in read_state(state)["gates"]["sync"]


def test_mid_run_mutation_reverted_before_idle_skips_respawn(tmp_path: Path) -> None:
    state = tmp_path / "revert.json"
    statuses: dict[str, str] = {}
    spawns: list[str] = []

    def spawn(_gate: str, _digest: str) -> str:
        rid = f"r_{len(spawns) + 1}"
        spawns.append(rid)
        statuses[rid] = "active"
        return rid

    orig = {"count": 10}
    temp = {"count": 11}
    assert run_gate("sync", orig, state, spawn, statuses.__getitem__).decision == "spawn"
    assert run_gate("sync", temp, state, spawn, statuses.__getitem__).decision == "coalesce"

    statuses["r_1"] = "idle"
    decision = run_gate("sync", orig, state, spawn, statuses.__getitem__)
    assert decision.decision == "skip"
    assert spawns == ["r_1"]
    assert "pendingFingerprint" not in read_state(state)["gates"]["sync"]


@pytest.mark.parametrize("active_state", sorted(ACTIVE_STATES))
def test_all_default_active_states_prevent_duplicate_spawn(tmp_path: Path, active_state: str) -> None:
    state = tmp_path / f"{active_state}.json"
    spawns: list[str] = []

    def spawn(_gate: str, _digest: str) -> str:
        spawns.append("r1")
        return "r1"

    assert run_gate("g", {"k": 1}, state, spawn, lambda _: active_state).decision == "spawn"
    assert run_gate("g", {"k": 1}, state, spawn, lambda _: active_state).decision == "active"
    assert run_gate("g", {"k": 2}, state, spawn, lambda _: active_state).decision == "coalesce"
    assert spawns == ["r1"]


def test_custom_active_states_override(tmp_path: Path) -> None:
    state = tmp_path / "custom.json"
    assert run_gate(
        "g", {"k": 1}, state, lambda _g, _h: "r1", lambda _: "queued", active_states=frozenset({"queued"})
    ).decision == "spawn"
    assert run_gate(
        "g", {"k": 1}, state, lambda _g, _h: "r2", lambda _: "queued", active_states=frozenset({"queued"})
    ).decision == "active"


def test_error_with_mutated_inputs_spawns_fresh_without_retry_penalty(tmp_path: Path) -> None:
    state = tmp_path / "mutated-error.json"
    statuses: dict[str, str] = {}
    spawns: list[str] = []

    def spawn(_gate: str, _digest: str) -> str:
        rid = f"r_{len(spawns) + 1}"
        spawns.append(rid)
        statuses[rid] = "active"
        return rid

    assert run_gate("g", {"v": 1}, state, spawn, statuses.__getitem__, max_retries=0).decision == "spawn"
    statuses["r_1"] = "error"
    d = run_gate("g", {"v": 2}, state, spawn, statuses.__getitem__, max_retries=0)
    assert d.decision == "spawn"
    assert d.run_id == "r_2"
    assert read_state(state)["gates"]["g"]["running"]["retryCount"] == 0


def test_multi_retry_budget_counts_accurately_and_latches(tmp_path: Path) -> None:
    state = tmp_path / "retries.json"
    statuses: dict[str, str] = {}
    spawns: list[str] = []

    def spawn(_gate: str, _digest: str) -> str:
        rid = f"r_{len(spawns) + 1}"
        spawns.append(rid)
        statuses[rid] = "active"
        return rid

    payload = {"doc": "bad"}
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=2).decision == "spawn"
    statuses["r_1"] = "error"
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=2).decision == "retry"
    assert read_state(state)["gates"]["g"]["running"]["retryCount"] == 1
    statuses["r_2"] = "error"
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=2).decision == "retry"
    assert read_state(state)["gates"]["g"]["running"]["retryCount"] == 2
    statuses["r_3"] = "error"
    latched = run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=2)
    assert latched.decision == "retry-needed"
    assert latched.run_id == "r_3"
    assert len(spawns) == 3


def test_retry_recovery_to_idle_promotes_processed_fingerprint(tmp_path: Path) -> None:
    state = tmp_path / "recover.json"
    statuses: dict[str, str] = {}
    spawns: list[str] = []

    def spawn(_gate: str, _digest: str) -> str:
        rid = f"r_{len(spawns) + 1}"
        spawns.append(rid)
        statuses[rid] = "active"
        return rid

    payload = {"doc": "transient"}
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=1).decision == "spawn"
    statuses["r_1"] = "error"
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=1).decision == "retry"
    statuses["r_2"] = "idle"
    assert run_gate("g", payload, state, spawn, statuses.__getitem__, max_retries=1).decision == "skip"
    checkpoint = read_state(state)["gates"]["g"]
    assert checkpoint["processedFingerprint"] == fingerprint(payload)
    assert "failure" not in checkpoint
    assert "running" not in checkpoint


def test_corrupt_checkpoint_shapes_fail_closed_and_recover_after_replace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "corrupt.json"
    inp = tmp_path / "in.json"
    inp.write_text('{"ok": true}', encoding="utf-8")

    for bad_content in ["", "[]", '{"gates": null}', '{"gates": 42}', "{truncated"]:
        state.write_text(bad_content, encoding="utf-8")
        with pytest.raises(GateError):
            run_gate("g", {"ok": True}, state, lambda _g, _h: "r1", lambda _: "idle")
        rc = cli_main(["--gate", "g", "--state", str(state), "--input-file", str(inp), "--prime"])
        assert rc == 1
        err_payload = json.loads(capsys.readouterr().err)
        assert err_payload["decision"] == "error"

    # Recovery after removing corrupt checkpoint restores normal operation
    state.unlink()
    rc = cli_main(["--gate", "g", "--state", str(state), "--input-file", str(inp), "--prime"])
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "prime"


def test_legacy_checkpoint_defaults_and_atomic_write_leaves_no_temp_files(tmp_path: Path) -> None:
    nested = tmp_path / "a" / "b" / "state.json"
    write_state(nested, {"gates": {}})
    leftovers = [p for p in nested.parent.iterdir() if p.name.startswith(f".{nested.name}.")]
    assert leftovers == []

    nested.write_text("{}", encoding="utf-8")
    loaded = read_state(nested)
    assert loaded == {"version": 2, "gates": {}}


def test_symlink_input_file_hashes_identically_to_target(tmp_path: Path) -> None:
    target = tmp_path / "real-inputs.json"
    target.write_text(json.dumps({"b": 2, "a": 1}), encoding="utf-8")
    link = tmp_path / "link-inputs.json"
    link.symlink_to(target)

    loaded_target = load_inputs(str(target), None)
    loaded_link = load_inputs(str(link), None)
    assert fingerprint(loaded_target) == fingerprint(loaded_link)

    state = tmp_path / "sym-state.json"
    assert run_gate("sym", loaded_target, state, lambda _g, _h: "r1", lambda _: "idle", prime=True).decision == "prime"
    assert run_gate("sym", loaded_link, state, lambda _g, _h: "r2", lambda _: "idle").decision == "skip"


def test_broken_symlink_and_missing_input_file_fail_with_exit_1(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "does-not-exist.json"
    broken = tmp_path / "broken-link.json"
    broken.symlink_to(missing)

    for bad_path in (missing, broken):
        with pytest.raises(GateError, match="input file unreadable"):
            load_inputs(str(bad_path), None)
        rc = cli_main(["--gate", "g", "--state", str(tmp_path / "s.json"), "--input-file", str(bad_path), "--prime"])
        assert rc == 1
        assert json.loads(capsys.readouterr().err)["decision"] == "error"


def test_cli_stdin_and_plain_text_input_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "stdin-state.json"
    monkeypatch.setattr(sys, "stdin", io.StringIO("plain non-json payload\nline2"))
    rc1 = cli_main(["--gate", "txt", "--state", str(state), "--input-file", "-", "--prime"])
    assert rc1 == 0
    out1 = json.loads(capsys.readouterr().out)
    assert out1["decision"] == "prime"
    assert out1["fingerprint"] == fingerprint({"raw": "plain non-json payload\nline2"})

    monkeypatch.setattr(sys, "stdin", io.StringIO("plain non-json payload\nline2"))
    rc2 = cli_main([
        "--gate", "txt",
        "--state", str(state),
        "--input-file", "-",
        "--spawn-cmd", f"{sys.executable} -c 'print(\"r1\")'",
        "--status-cmd", f"{sys.executable} -c 'print(\"idle\")'",
    ])
    assert rc2 == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "skip"


def test_cli_input_cmd_and_env_vars_passed_to_spawn_and_status(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "cmd-state.json"
    capture = tmp_path / "env.json"
    spawn_py = tmp_path / "spawn.py"
    status_py = tmp_path / "status.py"
    input_py = tmp_path / "input.py"

    spawn_py.write_text(
        "import json, os, pathlib\n"
        f"pathlib.Path({str(capture)!r}).write_text(json.dumps({{'g': os.environ['CHANGE_GATE_NAME'], 'h': os.environ['CHANGE_GATE_FINGERPRINT']}}), encoding='utf-8')\n"
        "print('log line')\n"
        "print('run_xyz')\n",
        encoding="utf-8",
    )
    status_py.write_text(
        "import os\n"
        "assert os.environ['CHANGE_GATE_RUN_ID'] == 'run_xyz'\n"
        "print('debug')\n"
        "print('idle')\n",
        encoding="utf-8",
    )
    input_py.write_text("import json; print(json.dumps({'k': 7}))\n", encoding="utf-8")

    spawn_script = f"{sys.executable} {spawn_py}"
    status_script = f"{sys.executable} {status_py}"
    input_cmd = f"{sys.executable} {input_py}"

    assert cli_main([
        "--gate", "envtest",
        "--state", str(state),
        "--input-cmd", input_cmd,
        "--spawn-cmd", spawn_script,
        "--status-cmd", status_script,
    ]) == 0
    out1 = json.loads(capsys.readouterr().out)
    assert out1["decision"] == "spawn"
    assert out1["runId"] == "run_xyz"
    recorded = json.loads(capture.read_text(encoding="utf-8"))
    assert recorded == {"g": "envtest", "h": fingerprint({"k": 7})}

    assert cli_main([
        "--gate", "envtest",
        "--state", str(state),
        "--input-cmd", input_cmd,
        "--spawn-cmd", spawn_script,
        "--status-cmd", status_script,
    ]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "skip"


def test_cli_error_cases_missing_input_empty_spawn_and_failing_commands(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "err-state.json"
    inp = tmp_path / "i.json"
    inp.write_text('{"x": 1}', encoding="utf-8")

    # Neither --input-file nor --input-cmd
    assert cli_main(["--gate", "g", "--state", str(state), "--prime"]) == 1
    assert "provide --input-file or --input-cmd" in json.loads(capsys.readouterr().err)["error"]

    # Failing --input-cmd
    assert cli_main([
        "--gate", "g", "--state", str(state),
        "--input-cmd", f"{sys.executable} -c 'import sys; sys.stderr.write(\"boom\"); sys.exit(3)'",
        "--prime",
    ]) == 1
    assert "boom" in json.loads(capsys.readouterr().err)["error"]

    # Empty --spawn-cmd output
    assert cli_main([
        "--gate", "g", "--state", str(state),
        "--input-file", str(inp),
        "--spawn-cmd", f"{sys.executable} -c 'print()'",
        "--status-cmd", f"{sys.executable} -c 'print(\"idle\")'",
    ]) == 1
    assert "empty run id" in json.loads(capsys.readouterr().err)["error"]

    # Empty gate name on --reset
    assert cli_main(["--gate", "   ", "--state", str(state), "--reset"]) == 1
    assert "non-empty" in json.loads(capsys.readouterr().err)["error"]


def test_prime_clears_latched_failure_on_new_baseline(tmp_path: Path) -> None:
    state = tmp_path / "prime-clear.json"
    statuses: dict[str, str] = {}

    def spawn(_gate: str, _digest: str) -> str:
        statuses["r1"] = "active"
        return "r1"

    assert run_gate("g", {"v": 1}, state, spawn, statuses.__getitem__, max_retries=0).decision == "spawn"
    statuses["r1"] = "error"
    assert run_gate("g", {"v": 1}, state, spawn, statuses.__getitem__, max_retries=0).decision == "retry-needed"

    primed = run_gate("g", {"v": 2}, state, spawn, statuses.__getitem__, prime=True)
    assert primed.decision == "prime"
    assert "failure" not in read_state(state)["gates"]["g"]
    assert run_gate("g", {"v": 2}, state, spawn, statuses.__getitem__).decision == "skip"


def test_cli_exit_code_2_persists_until_inputs_change(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "latch-cli.json"
    inp = tmp_path / "in.json"
    inp.write_text('{"v": 1}', encoding="utf-8")
    spawn_cmd = f"{sys.executable} -c 'print(\"r1\")'"
    err_status = f"{sys.executable} -c 'print(\"error\")'"

    assert cli_main([
        "--gate", "g", "--state", str(state), "--input-file", str(inp),
        "--max-retries", "1", "--spawn-cmd", spawn_cmd, "--status-cmd", err_status,
    ]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "spawn"

    assert cli_main([
        "--gate", "g", "--state", str(state), "--input-file", str(inp),
        "--max-retries", "1", "--spawn-cmd", spawn_cmd, "--status-cmd", err_status,
    ]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "retry"

    for _ in range(2):
        assert cli_main([
            "--gate", "g", "--state", str(state), "--input-file", str(inp),
            "--max-retries", "1", "--spawn-cmd", spawn_cmd, "--status-cmd", err_status,
        ]) == 2
        assert json.loads(capsys.readouterr().out)["decision"] == "retry-needed"

    inp.write_text('{"v": 2}', encoding="utf-8")
    assert cli_main([
        "--gate", "g", "--state", str(state), "--input-file", str(inp),
        "--max-retries", "1", "--spawn-cmd", spawn_cmd, "--status-cmd", err_status,
    ]) == 0
    assert json.loads(capsys.readouterr().out)["decision"] == "spawn"
