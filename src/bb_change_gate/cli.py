"""CLI and subprocess runner adapter for bb-change-gate."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

from .gate import GateError, reset_gate, run_gate


def _run_shell_command(cmd: str, env_extra: dict[str, str] | None = None) -> str:
    import os

    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run(cmd, shell=True, capture_output=True, text=True, env=env, check=False)
    if proc.returncode != 0:
        raise GateError(f"command failed ({proc.returncode}): {proc.stderr.strip() or proc.stdout.strip()}")
    return proc.stdout.strip()


def load_inputs(input_file: str | None, input_cmd: str | None) -> Any:
    if input_file:
        if input_file == "-":
            raw = sys.stdin.read()
        else:
            try:
                raw = Path(input_file).read_text(encoding="utf-8")
            except OSError as exc:
                raise GateError(f"input file unreadable: {input_file}") from exc
    elif input_cmd:
        raw = _run_shell_command(input_cmd)
    else:
        raise GateError("provide --input-file or --input-cmd")
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"raw": raw}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="change-gate",
        description="Run an agent or job only when its durable inputs hash-changed.",
    )
    parser.add_argument("--gate", required=True, help="Logical gate name (e.g. triage, sync).")
    parser.add_argument("--state", required=True, type=Path, help="Path to checkpoint JSON file.")
    parser.add_argument("--input-file", help="JSON/text input file path, or '-' for stdin.")
    parser.add_argument("--input-cmd", help="Shell command producing current durable inputs.")
    parser.add_argument("--spawn-cmd", help="Shell command returning a run_id when triggered.")
    parser.add_argument(
        "--status-cmd",
        help="Shell command receiving CHANGE_GATE_RUN_ID and printing idle|active|error.",
    )
    parser.add_argument("--prime", action="store_true", help="Record fingerprint without spawning.")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Clear stored state/failure latch for --gate and exit.",
    )
    parser.add_argument("--max-retries", type=int, default=1, help="Retries on unchanged error.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.reset:
            cleared = reset_gate(args.gate, args.state)
            print(json.dumps({"gate": args.gate, "decision": "reset", "cleared": cleared}, sort_keys=True))
            return 0
        inputs = load_inputs(args.input_file, args.input_cmd)
        if not args.prime and (not args.spawn_cmd or not args.status_cmd):
            raise GateError("--spawn-cmd and --status-cmd are required unless --prime is set")

        def spawn_cb(gate: str, digest: str) -> str:
            out = _run_shell_command(
                args.spawn_cmd,
                {"CHANGE_GATE_NAME": gate, "CHANGE_GATE_FINGERPRINT": digest},
            )
            if not out:
                raise GateError("spawn command returned empty run id")
            return out.splitlines()[-1].strip()

        def status_cb(run_id: str) -> str:
            out = _run_shell_command(
                args.status_cmd,
                {"CHANGE_GATE_RUN_ID": run_id},
            )
            return out.splitlines()[-1].strip()

        decision = run_gate(
            args.gate,
            inputs,
            args.state,
            spawn=spawn_cb,
            status=status_cb,
            prime=args.prime,
            max_retries=args.max_retries,
        )
    except GateError as exc:
        print(json.dumps({"gate": args.gate, "decision": "error", "error": str(exc)}), file=sys.stderr)
        return 1

    print(json.dumps(decision.to_dict(), sort_keys=True))
    return 2 if decision.decision == "retry-needed" else 0


if __name__ == "__main__":
    raise SystemExit(main())
