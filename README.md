# bb-change-gate

**Zero-LLM hash-based change gate for scheduled and event-driven agent fleets.**

Cron-triggered agents burn tokens and create race conditions when they wake up just to discover nothing changed—or worse, overlap with an earlier run that is still working. `bb-change-gate` puts a deterministic, file-locked SHA-256 checkpoint in front of any agent or workflow spawner:

- **Skip unchanged ticks at $0** (`skip`)
- **Coalesce mid-run changes** (`coalesce`) without double-spawning
- **Bounded retries + failure latching** (`retry` → `retry-needed`, exit code `2`) so a broken prompt/task cannot loop forever on cron
- **Atomic checkpoints** (`fcntl.flock` + `mkstemp` + `fsync` + `os.replace`)

Zero runtime dependencies (Python 3.11+ stdlib only).

## Installation

```bash
pip install -e .
```

## Python Quickstart

```python
from pathlib import Path
from bb_change_gate import run_gate

state = Path("/tmp/gate-state.json")
inputs = {"open_tickets": [{"id": "ENG-12", "status": "todo"}]}

decision = run_gate(
    "triage",
    inputs,
    state,
    spawn=lambda gate, digest: "run_001",
    status=lambda run_id: "idle",
)
print(decision.to_dict())
```

## CLI Usage

```bash
# Prime baseline without spawning
change-gate --gate triage --state /tmp/state.json --input-file inputs.json --prime

# Evaluate on subsequent ticks
change-gate --gate triage --state /tmp/state.json \
  --input-cmd "cat inputs.json" \
  --spawn-cmd "./scripts/spawn_worker.sh" \
  --status-cmd "./scripts/check_worker.sh"
```

Exit codes:
- `0`: `spawn`, `active`, `coalesce`, `skip`, `retry`, or `prime`
- `1`: invalid input, unreadable checkpoint, or runner error
- `2`: `retry-needed` (max retries exhausted on unchanged inputs)

## Documentation

- [Architecture & State Machine](docs/architecture.md)
- [Runnable Demo](examples/demo.py)

## Verification

```bash
pytest -q
python3 examples/demo.py
```

## License

MIT — Copyright (c) 2026 Mark Lerner
