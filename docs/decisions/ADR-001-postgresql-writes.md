# ADR-001: Commit each micro-batch and its scoreboard changes together

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

Nana needs queryable events within 30 seconds of landing and category counts roughly every minute. A failure after writing events but before updating the scoreboard would leave two different answers. A retry may also arrive after the database committed but before Spark recorded success. The supplied container has two CPUs and 4 GiB of memory.

## Decision

Use one PostgreSQL transaction per Spark Structured Streaming `foreachBatch` call, with one active writer for this feed. Commit the batch claim, source accounting, event changes, quarantine records and affected scoreboard minutes together, then allow Spark to record success.

## Alternatives considered

### Alternative A: Commit raw events and the scoreboard separately

- **How it would work:** Insert events first and run an independent periodic aggregation.
- **Why it is attractive:** The writer is simpler and the scoreboard can run less often.
- **Why rejected:** A failed refresh can leave the scoreboard behind committed events. A separate recovery procedure would be needed to prove the two agree.

### Alternative B: Commit each event individually

- **How it would work:** Insert one event and update its category count in one transaction.
- **Why it is attractive:** Each commit is small and a failed row is easy to locate.
- **Why rejected:** It adds a commit per event and leaves partly processed files visible. Load testing would need to account for the extra round trips.

## Consequences

- **What this buys:** Use a transaction-scoped advisory lock shared by all writers to this feed, then claim the unique pair of checkpoint generation and batch ID. A repeat claim returns without reapplying the batch. Stage bounded input, identify changed event IDs and recompute only affected UTC minutes and categories, including any old contribution removed by a conflict. Clear a previous count if the last contributing event disappears.
- **What this costs:** Writers queue behind the lock. All write paths must use it. Restrict direct writes to the pipeline role, keep analyst access read-only and bound lock waits. Propagate write failures so Spark can retry from the checkpoint.
- **What it costs the client if I am wrong:** A slow transaction can breach the freshness target. An incomplete update can prompt Nana to change an offer based on stale counts.
- **What would make me revisit this:** Sustained backlog or lock waits during the triple-volume and flash-sale runs. Measure commit time and file-to-query delay separately before adding writers.

## What this survives

A failure before commit should roll back the claim and all changes. A retry after a successful commit should find the claim. A fresh checkpoint requires a new generation because batch numbers can restart. Event-level protection remains in force across generations.

These are design commitments. Verify them with a mid-write kill, a retry after commit and concurrent writer attempts. Measure freshness from observed landing to visibility through an independent database connection. A timestamp recorded inside the transaction alone cannot prove visibility.
