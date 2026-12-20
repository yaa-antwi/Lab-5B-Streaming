# ADR-001: Apply each streaming batch to PostgreSQL within one transaction

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs a live shopper activity scoreboard that becomes queryable within 30 seconds of file arrival. Each incoming batch can contain valid events, identical duplicates, conflicting event versions and malformed records.

Processing a batch requires coordinated changes to raw_events, quarantine, scoreboard_minute and processed_batches. If raw events are committed but the scoreboard update fails, the published figures become incomplete. If the scoreboard is updated but batch completion is not recorded, restarting the application could apply the same activity twice.

The application must preserve consistency during interruptions while operating within two Spark CPUs, 4 GiB container memory and 2 GB driver memory.

The measured normal workload is approximately 26 events per second, rising to approximately 79 events per second at triple demand. The write strategy must accommodate these workloads without introducing missing records, duplicate activity or inconsistent scoreboard totals.

## Decision

Use Spark foreachBatch and PostgreSQL COPY to transfer each micro-batch into a temporary staging table, then apply record classification, raw event storage, quarantine, scoreboard recalculation and batch completion within one database transaction. Use a transaction-level advisory lock to prevent competing batch writers from applying changes simultaneously.

## Alternatives considered

### Alternative A: Separate Spark JDBC writes

- **How it would work:** Write raw events, quarantined records, scoreboard results and batch completion records through separate JDBC operations.
- **Why it is attractive:** Spark provides built-in JDBC integration and supports parallel database writes.
- **Why rejected:** Separate write operations do not automatically share one database transaction. A failure between operations could leave raw events, scoreboard totals and batch completion records inconsistent.

### Alternative B: Commit each event individually

- **How it would work:** Validate and write each incoming event through its own database transaction.
- **Why it is attractive:** Individual events could become available without waiting for the entire batch.
- **Why rejected:** Repeated database operations and transaction commits would introduce additional overhead. Recovering a partially processed batch would also require more complicated coordination between event storage and batch completion.

### Alternative C: Separate ingestion from scoreboard refresh

- **How it would work:** Commit incoming raw events immediately and use a separate scheduled process to recalculate the scoreboard.
- **Why it is attractive:** Ingestion and reporting could operate independently, allowing each process to be managed and scaled separately.
- **Why rejected:** The published scoreboard could temporarily disagree with accepted raw events. An additional processing schedule would also consume part of the 30-second freshness allowance.

## Consequences

- **What this buys:** Raw events, quarantined records, scoreboard changes and batch completion remain consistent. PostgreSQL rolls back uncommitted changes when a transaction fails. The committed batch ledger prevents a successful database transaction from being applied again if Spark fails before recording checkpoint completion. Bulk transfer reduces individual insert overhead, while targeted scoreboard recalculation avoids rebuilding unaffected reporting periods.
- **What this costs:** PostgreSQL performs record classification, duplicate detection, conflict handling and scoreboard recalculation within each transaction. Larger batches can hold locks for longer and delay subsequent processing. Serialising batch application limits concurrent write throughput. The solution also requires additional SQL logic, database permissions and transaction management.
- **What it costs the client if I am wrong:** Slow database writes could create a growing backlog and leave Nana working with outdated promotional figures. Incorrect transaction handling could produce incomplete or inflated activity totals. Increasing database resources without identifying the actual bottleneck would introduce unnecessary operating costs.
- **What would make me revisit this:** Repeated freshness breaches attributable to database writes, sustained growth in outstanding records, excessive transaction duration, database lock contention or a requirement for multiple independent writers. Any replacement must preserve complete source reconciliation, duplicate protection and consistency between accepted events and the scoreboard.

## What this survives

**Failure before database commit.** Raw event changes, quarantine changes, scoreboard recalculation and batch completion belong to the same transaction. Uncommitted changes are rolled back rather than leaving partially committed batch results.

**Failure after database commit.** The committed batch ledger identifies previously completed batches. Retrying an identical committed batch does not apply its database effects again.

**Competing writers.** The transaction-level advisory lock prevents cooperating batch writers from applying changes simultaneously. Earlier integrity checks confirmed the competing-writer protection. This does not establish that every possible database deadlock is impossible.

**Normal and triple demand.** The warm freshness measurement processed ten files containing 658 source records. Median freshness was 2.130 seconds and the worst observation was 2.645 seconds. At triple demand, all 4,837 source records reconciled and the worst freshness was 16.970 seconds.

**Abrupt interruption.** The isolated recovery drill preserved the first committed batch of 106 source records following forced application termination. Restarting with the existing checkpoint accounted for all 554 source occurrences, including two duplicates. The scoreboard matched the 552 accepted events with zero differences.

**Higher demand.** All seven load workloads reconciled their source records and produced zero scoreboard differences. Freshness failed at 440 and 500 requested events per second. The experiments did not isolate database write performance from file admission, parsing or other processing costs.

The exact database operation in progress during the forced termination was not captured. The recovery drill establishes preservation of committed data and successful recovery, but does not independently establish the precise mid-write interruption point.