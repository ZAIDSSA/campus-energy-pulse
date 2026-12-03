# Architecture

```mermaid
flowchart LR
  G[Fixed-seed Python generator] --> R[Registry and schedules]
  G --> J[JSONL batches and availability clock]
  J --> B[Delta Bronze exact raw receipts]
  R --> V[Validation and revision rules]
  B --> V
  V --> Q[Delta quarantine with reasons]
  V --> H[Delta revision history and first availability]
  H --> S[Conditional Delta MERGE current Silver]
  S --> D[Affected original building-day Gold]
  H --> F[Features as of prediction cutoff]
  R --> F
  D --> E[Reports chart and lineage]
  F --> E
  Q --> E
  E --> C[Commit batch checkpoint]
```

A pending write plan is saved before table writes. If execution stops midway, the same plan is reapplied before advancing to another batch. The checkpoint contains completed IDs, source checksums, availability timestamps, the seen-event map and a fixed-reference hash. Atomic file replacement is used for checkpoint and reports; Delta commits handle each table independently. Only one writer is supported.

Quality reports count **messages** for received, duplicate, rejected, late-valid, stale and new/corrected update actions. A corrected message is not a new unique interval. `current_unique_readings` counts distinct accepted business keys. Late means availability is more than one hour after the interval end, including the simulated batching delay. Categories such as late-valid overlap update categories, so they should not all be summed. Completed-batch replay returns a skip result and does not manufacture a new receipt or quality report.

The simulation release clock determines historical pipeline availability; provider receipt time alone is never enough for a feature to use a reading. Every feature read also requires interval end <= prediction time. Missing slot means unknown, not a zero-valued slot.
