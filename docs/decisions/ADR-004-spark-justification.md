# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs shopper activity to become queryable within 30 seconds so that she can respond to changing demand during promotions.

The measured normal feed was approximately 26 events per second. The triple-volume workload was approximately 79 events per second.

The implementation must preserve malformed records, prevent repeated deliveries from inflating counts, handle conflicting event versions and late arrivals, and recover after interruption.

Spark introduces runtime and operational costs. Its use needs to be justified against a simpler consumer that could write directly to PostgreSQL.

Seven historical load tests were conducted using Spark 4.1.3 with two CPUs, 4 GiB container memory and 2 GB driver memory.

| Requested events/s | Achieved events/s | Median freshness | p95 freshness | Worst freshness | Target met? |
|---:|---:|---:|---:|---:|---|
| 26 | 25.71 | 4.891 s | 13.028 s | 13.163 s | Yes |
| 79 | 77.59 | 5.148 s | 15.111 s | 16.970 s | Yes |
| 130 | 128.38 | 6.141 s | 13.052 s | 15.511 s | Yes |
| 260 | 259.19 | 15.908 s | 18.346 s | 21.183 s | Yes |
| 320 | 317.56 | 21.310 s | 26.874 s | 28.914 s | Yes |
| 440 | 437.64 | 32.753 s | 52.971 s | 55.497 s | No |
| 500 | 494.05 | 48.406 s | 73.478 s | 75.842 s | No |

All seven historical workloads reconciled their source records, preserved valid event uniqueness and produced zero scoreboard differences.

Additional resource measurements were subsequently conducted at normal and triple demand using the same two-CPU and 4 GiB Spark allocation.

| Resource measurement | Normal | Triple |
|---|---:|---:|
| Mean sampled Spark CPU | 164.25% | 147.21% |
| Peak sampled Spark CPU | 204.42% | 203.56% |
| Mean CPU allocation used | 82.13% | 73.61% |
| Peak sampled Spark memory | 1,148.93 MiB | 1,337.34 MiB |
| Observed memory headroom | 2,947.07 MiB | 2,758.66 MiB |

Both additional workloads met the 30-second freshness requirement, reconciled all source occurrences and cleared their remaining backlogs.

The normal workload achieved 25.88 generated events per second against a request of 26. The triple workload achieved 78.06 against a request of 79.

The historical benchmark establishes an operating boundary for the tested configuration. The highest passing workload was 320 requested events per second, while 440 and 500 events per second failed the freshness requirement.

## Decision

Retain the existing Spark Structured Streaming application and PostgreSQL transaction design for the current workload and projected triple-volume demand.

Review processing capacity before accepting sustained workloads approaching 260 events per second or higher. Do not rely on the existing configuration for workloads at or above the demonstrated 440 events per second failure point.

## Alternatives considered

### Alternative A: Python file consumer with PostgreSQL

- **How it would work:** A continuously running Python process would discover completed files, parse CSV records, validate events and transfer batches through PostgreSQL COPY. It would reuse the existing transactional duplicate, conflict, quarantine and scoreboard rules. A persistent file-processing record would support restart recovery.
- **Why it is attractive:** The normal workload is modest. A single consumer could reduce runtime dependencies, memory requirements and startup overhead. PostgreSQL already performs much of the write-safety work.
- **Why rejected:** Replacing the working application would require implementing and validating file discovery, recovery, incomplete transfers and equivalent transformation behaviour. The current implementation already meets the measured normal and triple-volume requirements. A Python consumer remains a credible option for a smaller deployment, but its comparative throughput, peak memory and recovery performance have not been measured.

### Alternative B: Scheduled batch processing

- **How it would work:** A scheduled process would periodically scan the landing directory and submit available files to PostgreSQL.
- **Why it is attractive:** The existing batch processing functions could be reused with limited additional infrastructure.
- **Why rejected:** Scheduling delay and process startup would consume part of the 30-second freshness allowance. Overlapping executions and interrupted runs would also require additional coordination. The brief requires a continuously running streaming query.

### Alternative C: Spark with an additional message broker

- **How it would work:** Incoming shopper events would first be published to a message broker, and Spark would consume the events from that broker before writing them to PostgreSQL.
- **Why it is attractive:** A broker can separate producers and consumers, retain messages and support multiple independent consumers.
- **Why rejected:** The current feed already arrives as completed files. The existing streaming application uses persistent checkpoints, replay protection and transactional database writes. No demonstrated requirement for multiple independent consumers or a separate message queue justifies the additional infrastructure and operational cost.

### Alternative D: Increase processing resources immediately

- **How it would work:** Allocate additional CPU and memory to the existing Spark application.
- **Why it is attractive:** Additional resources could reduce processing time if computation or memory pressure is the limiting factor.
- **Why rejected:** Normal and triple-volume demand already meet the target. The current ten-file admission limit and database transfer path also influence throughput. Additional hardware would introduce cost without establishing which constraint it resolves.

## Consequences

- **What this buys:** A tested continuous ingestion path, checkpoint recovery, shared transformation rules and demonstrated capacity at three times normal demand. The existing implementation also supports duplicate-safe replay and transactional scoreboard updates. Re-uploading 2,496 source occurrences preserved raw event contents, quarantine contents, valid events and scoreboard results.
- **What this costs:** Spark requires a JVM, additional memory, checkpoint management and operational knowledge. The database transfer also depends on the driver processing records incrementally. The implementation is more complex than a single Python consumer.
- **What it costs the client if I am wrong:** An unnecessarily complex platform increases operating and maintenance costs. Insufficient capacity leaves Nana working with stale promotional figures. At 500 events per second, 325 of 379 files missed the freshness target despite eventual reconciliation.
- **What would make me revisit this:** Sustained demand approaching 260 events per second, growing outstanding records, repeated freshness alerts, infrastructure cost pressure or evidence that a simpler consumer meets the same correctness and recovery requirements at lower total cost.

## What this survives

The normal and triple-demand tests show that the existing configuration meets the 30-second requirement at the measured operating volumes. The seven historical workloads also establish that the configuration meets the requirement through 320 requested events per second, although outstanding records increase considerably at the higher passing rates.

The implementation also has evidence beyond throughput testing.

**Repeated delivery and replay**

A deliberate replay of 2,496 source occurrences preserved raw event contents, quarantine contents, valid events and published scoreboard results. This supports the decision to retain the existing batch identity and event-level duplicate protection.

**Unexpected application interruption**

A genuine laptop shutdown was followed by successful recovery using the original checkpoint.

| Measurement | Before shutdown | After recovery |
|---|---:|---:|
| Source occurrences | 4,718 | 4,718 |
| Committed batches | 6 | 6 |
| Latest batch ID | 5 | 5 |
| Raw event versions | 4,670 | 4,670 |
| Quarantined records | 22 | 22 |
| Valid events | 4,647 | 4,647 |
| Scoreboard activities | 4,647 | 4,647 |

The original query identity was preserved. The application subsequently processed another 515 source records.

This demonstrates checkpoint recovery after an unexpected shutdown. It does not establish that the shutdown happened during an active database write, so it is supporting recovery evidence rather than a completed instructor-directed mid-batch incident drill.

**Freshness monitoring and recovery**

The independent freshness monitor detected an outstanding file at 32.8 seconds, delivered an alert to the operations inbox and subsequently sent a recovery notification using the same incident identifier.

The monitor used a 30-second threshold and a five-second checking interval.

Following recovery, the system contained:

- 108 physical landing files.
- 108 completed files.
- 24 committed database batches.
- 8,503 reconciled source occurrences.
- 5,908 valid events with 5,908 unique identifiers.
- 4,996 views.
- 746 cart additions.
- 166 purchases.
- Zero outstanding files.

The latest batch contained 116 source records: 113 accepted events and three quarantined records. The scoreboard increased by exactly 113 activities.

The observed incident duration was 255.2 seconds. This includes the deliberate waiting period before restarting ingestion and is not the time Spark required to process the additional records.

**Higher demand**

At 260 events per second, 3,894 records remained outstanding when generation stopped. At 320 events per second, the worst delay reached 28.914 seconds and 7,078 records remained outstanding.

At 440 events per second, 193 of 334 files exceeded the freshness target. At 500 events per second, 325 of 379 files exceeded it.

The observed one-minute freshness boundary lies between 320 and 440 requested events per second. This is a boundary for the tested hardware and configuration, not a universal Spark capacity limit.

**Late and conflicting events**

The database classifies incoming records into new, duplicate, conflicting and quarantined outcomes. Batch reconciliation checks that these outcomes account for every source occurrence.

When an event ID becomes disputed, previously accepted versions are withdrawn from the valid-events view. The affected scoreboard minutes are recalculated from the remaining accepted events rather than incrementing previous totals.

**A change to a queue**

The normalisation, event identity, conflict handling, quarantine and transactional scoreboard rules remain applicable.

File discovery and file-position tracking would need to be replaced with topic, partition and offset handling. The new source would require its own checkpoint and replay verification.

**When the recommendation changes**

For a new deployment restricted to approximately 26 events per second, I would evaluate a lightweight Python consumer first because the current volume alone does not require distributed processing.

For the existing deployment, I would retain the proven implementation through the measured triple-volume workload.

At sustained demand approaching 260 events per second, I would require a capacity review because outstanding records and freshness times are already increasing. At 440 events per second and above, I would reject the current configuration for the 30-second service requirement.

The alternative Python consumer was evaluated as a design option. Its maximum throughput, peak memory and recovery performance have not been measured. Therefore, the exact volume at which Python becomes preferable to Spark has not been established.