# ADR-001: Apply each streaming batch to PostgreSQL within one transaction

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs incoming shopper activity to become queryable within 30 seconds. She also needs confidence that an interrupted write cannot leave the scoreboard inconsistent with the underlying events.

Each incoming batch can contain valid events, identical repeats, conflicting versions and malformed records. A conflict can also invalidate an event accepted in an earlier batch.

Writing these outcomes independently creates a risk that one operation succeeds while another fails. A retry could then duplicate activity or leave the scoreboard incomplete.

PostgreSQL is the existing analytics database. The solution must operate within the supplied local infrastructure.

## Decision

I use Spark Structured Streaming with `foreachBatch` and PostgreSQL `COPY` to transfer each micro-batch into a temporary staging table. I apply event classification, raw event storage, quarantine, affected scoreboard recalculation and batch completion within one PostgreSQL transaction, protected by a transaction-level advisory lock.

## Alternatives considered

### Alternative A: Separate Spark JDBC writes

- **How it would work:** Write raw events, quarantine records and scoreboard updates through separate JDBC operations.
- **Why it is attractive:** Spark supports JDBC writes directly, and separate operations can be straightforward to implement.
- **Why rejected:** Independent writes could commit separately. An interruption could leave accepted events and scoreboard counts inconsistent, requiring additional recovery logic.

### Alternative B: Commit each event individually

- **How it would work:** Validate and commit each incoming event through a separate database transaction.
- **Why it is attractive:** Individual failures are easy to isolate, and each transaction handles a small amount of data.
- **Why rejected:** Repeated database calls and commits increase processing overhead. A partially completed batch also becomes harder to reconcile and recover.

### Alternative C: Refresh the scoreboard separately

- **How it would work:** Commit raw events immediately and run a separate process to update the scoreboard.
- **Why it is attractive:** Event ingestion and reporting could be scheduled and scaled independently.
- **Why rejected:** The scoreboard could remain stale after raw events become available. A separate refresh process would also introduce another failure and recovery path.

## Consequences

- **What this buys:** The database publishes a complete batch or rolls it back. Source counts are checked before application, and affected scoreboard totals are reconciled against accepted events before commit. A competing batch writer is rejected while another application transaction holds the advisory lock.
- **What this costs:** Records pass through the Spark driver incrementally using `toLocalIterator()` and PostgreSQL `COPY`. This avoids loading the entire batch into driver memory, but the transfer and database application remain potential throughput constraints. A rejected competing writer requires a retry.
- **What it costs the client if I am wrong:** Slow transactions could delay promotion reporting. Incorrect transaction boundaries could leave Nana making decisions from incomplete or inflated activity counts.
- **What would make me revisit this:** Sustained growth in outstanding records, repeated lock contention, database writes consuming a significant share of the freshness target or a requirement for multiple independent writers.

## What this survives

**Interrupted writes.** A failure before commit rolls back the transaction. A retry after commit is checked against the committed batch history. Automated integration tests covered connection loss before commit, retry after commit, incomplete source transfer, interrupted conflict correction and competing writers.

The isolated recovery rehearsal accounted for all 554 source occurrences after an abrupt termination. Two identical repeats were excluded, leaving 552 accepted events and matching scoreboard activity. The exact database operation in progress at termination was not captured.

**Triple demand.** The original triple-demand benchmark processed 4,837 source occurrences with zero scoreboard differences. On two CPUs and 4 GiB of Spark container memory, the worst observed freshness was 16.970 seconds.

**A queue replacing the folder.** The transaction, event classification and scoreboard recalculation can remain in PostgreSQL. The source adapter would need to provide queue-specific delivery identities and positions in place of file metadata.