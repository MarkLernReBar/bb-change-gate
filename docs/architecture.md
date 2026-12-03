# Architecture & State Machine

`bb-change-gate` sits between a cron/scheduler tick and an expensive agent or workflow runner. Instead of waking an LLM every N minutes to ask "did anything change?", the gate hashes canonicalized durable inputs and consults an `flock`-protected atomic checkpoint.

## Decision Lifecycle

```
  [inputs] ─▶ SHA-256 ─▶ lock(state.json.lock) ─▶ inspect checkpoint[gate]
                                │
        ┌───────────────────────┼───────────────────────┐
        ▼                       ▼                       ▼
   running != None        failure == digest      processed == digest
   poll status(runId)     return retry-needed    return skip ($0)
        │                 (exit code 2)
        ├── active + same hash    ──▶ active
        ├── active + new hash     ──▶ coalesce (record pendingFingerprint)
        ├── idle                  ──▶ promote processedFingerprint, then re-evaluate
        └── error + retries left  ──▶ retry (increment retryCount)
            error + exhausted     ──▶ latch failure{fingerprint} -> retry-needed
```

## Guarantees

1. **Zero-LLM no-op**: Unchanged inputs never invoke `spawn`.
2. **Coalescing**: Concurrent input mutations while a worker is active never spawn duplicate overlapping runs; the next tick after `idle` picks up the latest state.
3. **Crash safety**: Checkpoints are written via `tempfile.mkstemp` + `os.fsync` + `os.replace` under an exclusive `fcntl.flock` lock.
4. **Failure latching**: Deterministic errors retry at most `max_retries` times on the same fingerprint, then hold at `retry-needed` (exit code `2`) until inputs change or an operator intervenes.
