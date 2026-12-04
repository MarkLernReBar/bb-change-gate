# bb-change-gate

**Zero-LLM hash-based change gate for scheduled and event-driven agent fleets.**

Cron-triggered agents burn tokens and create race conditions when they wake up just to discover nothing changed—or worse, overlap with an earlier run that is still working. `bb-change-gate` puts a deterministic, `flock`-synchronized SHA-256 checkpoint in front of any agent or workflow spawner:

- **Skip unchanged ticks at $0** (`skip`)
- **Coalesce mid-run changes** (`coalesce`) without double-spawning
- **Bounded retries + failure latching** (`retry` → `retry-needed`, exit code `2`) so a broken prompt/task cannot loop forever on cron
- **Atomic checkpoints** (`fcntl.flock` + `mkstemp` + `fsync` + `os.replace`)

Zero runtime dependencies (Python 3.11+ stdlib only).


## Demo Video

[![Watch bb-change-gate demo](assets/demo-poster.png)](assets/demo.mp4)

*[Watch the 15-second interactive product demo (MP4)](assets/demo.mp4)*

## State Machine

```mermaid
flowchart LR
  IN[Durable Inputs] --> H[Canonical SHA-256]
  H --> L[flock + Read Checkpoint]
  L -->|running = active| C{Same hash?}
  C -->|yes| A[active: wait]
  C -->|no| CO[coalesce: record pending]
  L -->|running = idle| P[Promote processedFingerprint]
  L -->|running = error| R{Retries left?}
  R -->|yes| RT[retry: spawn +1]
  R -->|no| FL[retry-needed: exit 2]
  P --> EQ{Hash == processed?}
  EQ -->|yes| SK[skip: $0 no-op]
  EQ -->|no| SP[spawn: start run]
```

## Installation

```bash
pip install "git+https://github.com/MarkLernReBar/bb-change-gate.git"
# or, from a checkout:
pip install -e ".[dev]"
```

## Python Quickstart

```python
import tempfile
from pathlib import Path
from bb_change_gate import run_gate

with tempfile.TemporaryDirectory() as tmp:
    state = Path(tmp) / "gate-state.json"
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

# Clear a failure latch or processed checkpoint
change-gate --gate triage --state /tmp/state.json --reset
```

Exit codes:
- `0`: `spawn`, `active`, `coalesce`, `skip`, `retry`, `prime`, or `reset`
- `1`: invalid input, unreadable checkpoint, or runner error
- `2`: `retry-needed` (max retries exhausted on unchanged inputs)

## Documentation

- [Architecture & State Machine](docs/architecture.md)
- [Runnable Demo](examples/demo.py)
- [Changelog](CHANGELOG.md)

## Verification

```bash
ruff check src tests examples
mypy src --ignore-missing-imports
pytest -v
PYTHONPATH=src python3 examples/demo.py
```

## License

MIT — Copyright (c) 2026 Mark Lerner
