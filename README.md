# bb-change-gate

**Scheduled agent fleets burn LLM spend on idle queues, collide with overlapping cron runs, and loop forever on broken inputs.**
`bb-change-gate` puts a deterministic, `fcntl.flock`-synchronized SHA-256 checkpoint in front of any agent spawner, skipping unchanged ticks in under 1 ms at `$0` LLM spend with zero runtime dependencies beyond the Python 3.11+ standard library.

[![CI](https://github.com/MarkLernReBar/bb-change-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/MarkLernReBar/bb-change-gate/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)
![35 tests passing](https://img.shields.io/badge/tests-35%20passing-brightgreen.svg)
![stdlib only](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen.svg)
[![MIT License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

![bb-change-gate demo](assets/demo.gif)

[Watch full-resolution MP4](assets/demo.mp4)

## Why standard approaches break

Cron jobs fire on wall-clock time, not on state changes. Waking an agent every five minutes to check whether a queue moved wastes tokens, spawns duplicate workers over slow runs, and turns a deterministic error into a runaway bill.

| Failure mode | What naive setups do | What bb-change-gate guarantees mechanically |
| --- | --- | --- |
| Idle cron ticks burning tokens | Wake the LLM on every 5-minute tick (8,640 ticks per 30-day month) only to discover nothing changed. | Computes canonical JSON SHA-256 over durable inputs and returns `skip` at `$0` LLM spend (`0.28 ms` measured per tick on a 50-item queue). |
| Overlapping cron collisions | Spawn a second agent while the first run is still active, creating duplicate writes and mid-flight races. | Synchronizes on an exclusive `fcntl.flock`, returns `active` when inputs match, and returns `coalesce` when inputs mutate mid-run by storing `pendingFingerprint` until the active run settles to `idle`. |
| Runaway retry loops on broken inputs | Re-run a failing prompt or malformed payload every tick until someone notices the spend alert. | Caps retries on identical inputs (`max_retries = 1` by default), latches `retry-needed`, and exits with code `2` at `$0` until inputs change or `--reset` clears the latch. |
| Torn checkpoints under crashes or concurrent ticks | Overwrite a JSON state file directly with `open(..., "w")`, truncating state if a worker dies mid-write. | Writes checkpoints atomically with `tempfile.mkstemp`, `flush`, `os.fsync`, and `os.replace` while holding `fcntl.flock`. |

### Concrete cron cost math

A 5-minute cron fires `8,640` ticks per 30-day month per agent (`12` ticks per hour across `720` hours). The table below models illustrative unit economics at `$0.05` per LLM wake when inputs change on 5% of ticks (`432` changed ticks, `8,208` idle ticks):

| Scenario (5-minute cron, `$0.05` per LLM wake) | Ungated LLM cron | With `bb-change-gate` | Waste eliminated |
| --- | --- | --- | --- |
| 1 agent, 30 days (`8,640` ticks, 5% changed) | `8,640` wakes (`$432.00`) | `432` spawns, `8,208` skips at `$0` (`$21.60`) | `$410.40` per month (95% fewer wakes) |
| 10-agent fleet, 30 days (`86,400` ticks, 5% changed) | `86,400` wakes (`$4,320.00`) | `4,320` spawns, `82,080` skips at `$0` (`$216.00`) | `$4,104.00` per month (95% fewer wakes) |
| 1 agent stuck on deterministic error for 24 hours (`288` ticks) | `288` failed wakes (`$14.40`) | `2` runs (`max_retries = 1`), then `286` latched `exit 2` ticks (`$0.10`) | `$14.30` per day and zero retry storm |

## Verify in 30 seconds

Install with dev dependencies, run all 35 tests, and run the offline 5-tick proof with zero API keys:

```bash
pip install -e ".[dev]"
pytest -q
PYTHONPATH=src python3 examples/demo.py
```

Or install directly from GitHub:

```bash
pip install "git+https://github.com/MarkLernReBar/bb-change-gate.git"
```

`examples/demo.py` drives five consecutive ticks across new inputs, an unchanged active run, a mid-run mutation, post-completion respawn, and an unchanged idle skip. Real captured output:

```text
Tick 1 (new inputs):       spawn run_1
Tick 2 (active, same):     active run_1
Tick 3 (active, changed):  coalesce run_1
Tick 4 (idle -> changed):  spawn run_2
Tick 5 (idle, unchanged):  skip
PASS: 5 ticks produced exactly 2 agent spawns.
```

## Architecture and core mechanics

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

Every call to `run_gate()` hashes canonical JSON (`sort_keys=True`, compact separators, ASCII encoding) with SHA-256, acquires an exclusive `fcntl.flock` on `<state>.lock`, reads the checkpoint, transitions through the deterministic state machine, and persists the updated state with `mkstemp`, `fsync`, and `os.replace`.

## Python quickstart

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

## CLI usage and exit codes

```bash
# Prime baseline without spawning an initial run.
change-gate --gate triage --state /tmp/state.json --input-file inputs.json --prime

# Evaluate on subsequent cron ticks.
change-gate --gate triage --state /tmp/state.json \
  --input-cmd "cat inputs.json" \
  --spawn-cmd "./scripts/spawn_worker.sh" \
  --status-cmd "./scripts/check_worker.sh"

# Clear a failure latch or processed checkpoint.
change-gate --gate triage --state /tmp/state.json --reset
```

Exit codes follow three states:

- `0` means `spawn`, `active`, `coalesce`, `skip`, `retry`, `prime`, or `reset`.
- `1` means invalid input, an unreadable checkpoint, or a runner callback error.
- `2` means `retry-needed` because `max_retries` was exhausted on unchanged inputs.

## Documentation and development

Read the state machine specification and runner contract in the repository docs:

- [Architecture and state machine](docs/architecture.md)
- [Runnable demo](examples/demo.py)
- [Changelog](CHANGELOG.md)

Run linting, type checks, tests, and the offline proof:

```bash
ruff check src tests examples
mypy src --ignore-missing-imports
pytest -v
PYTHONPATH=src python3 examples/demo.py
```

## License

MIT License. Copyright (c) 2026 Mark Lerner. See [LICENSE](LICENSE).

<!-- PORTFOLIO_STACK_START -->
## Part of the Proof-Carrying Agents stack

This repository belongs to **Layer 6. Fleet operations, durable kernels, billing, and economics** in Mark Lerner's open-source [Proof-Carrying Agents portfolio](https://github.com/MarkLernReBar). Every repository replaces prompt guesswork with a mechanical check you can verify offline.

| Repository | Mechanical guarantee |
| --- | --- |
| [deepfleet](https://github.com/MarkLernReBar/deepfleet) | Self-hostable mission control for LangChain Deep Agents with Python worker and code eject |
| [antigravity-plugin-openrouter](https://github.com/MarkLernReBar/antigravity-plugin-openrouter) | Native multi-model OpenRouter subagents and live CoT/cost MCP App telemetry |
| [sender-lifecycle-guard](https://github.com/MarkLernReBar/sender-lifecycle-guard) | Pin-first multi-rep sender identity routing and advisory-locked departed-sender freeze and atomic reassignment engine |
| [pg-stripe-credit-guard](https://github.com/MarkLernReBar/pg-stripe-credit-guard) | Monotonic Stripe webhook watermarks, subscription tombstones, and atomic PostgreSQL credit deduction guards in TypeScript and SQL |
| [agent-motion-runtime](https://github.com/MarkLernReBar/agent-motion-runtime) | Motion-routed LangGraph middleware, prose-first gate, and algebraic capability gates |
| [durable-agent-kernel](https://github.com/MarkLernReBar/durable-agent-kernel) | Crash-resumable batch kernel with fencing tokens, canary circuit breakers, and redaction |
| [agent-bandit-policy](https://github.com/MarkLernReBar/agent-bandit-policy) | Stdlib contextual-bandit step selection, early-stop guardrails, and SQLite audit logs |
| **bb-change-gate** (this repo) | Zero-LLM flock SHA-256 cron change gate skipping idle wakes at $0 |
| [survive-cap](https://github.com/MarkLernReBar/survive-cap) | Pure-Python Kaplan-Meier survival curves preventing 2.4x multi-step queue overbooking |

Explore all 6 layers and the complete 50-repository architecture map on the [MarkLernReBar profile](https://github.com/MarkLernReBar).
<!-- PORTFOLIO_STACK_END -->
