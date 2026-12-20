# ADR-004: Retain Spark for shopper event streaming within the demonstrated operating range

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs shopper activity to become queryable within 30 seconds so that she can respond to changing demand during promotions.

The normal feed produces approximately 26 events per second. Tripling demand raises this to approximately 79 events per second.

The implementation must preserve malformed records, prevent repeated deliveries from inflating counts, handle late arrivals and recover after interruption.

Spark introduces runtime and operational costs. Its use needs to be justified against a simpler consumer that could write directly to PostgreSQL.

Seven load tests were conducted with two Spark CPUs, 4 GiB container memory and 2 GB driver memory.

| Requested events/s | Achieved events/s | Worst freshness | Target met? |
|---:|---:|---:|---|
| 26 | 25.71 | 13.163 s | Yes |
| 79 | 77.59 | 16.970 s | Yes |
| 130 | 128.38 | 15.511 s | Yes |
| 260 | 259.19 | 21.183 s | Yes |
| 320 | 317.56 | 28.914 s | Yes |
| 440 | 437.64 | 55.497 s | No |
| 500 | 494.05 | 75.842 s | No |

All seven workloads reconciled their source records and produced zero scoreboard differences.

## Decision

Retain the existing Spark Structured Streaming application and PostgreSQL transaction design for current and projected triple-volume demand. Reassess processing capacity before accepting sustained workloads approaching 260 events per second or higher.

## Alternatives considered

### Alternative A: Python file consumer with PostgreSQL

- **How it would work:** A continuously running Python process would discover completed files, parse CSV records, validate events and transfer batches through PostgreSQL COPY. It would reuse the existing transactional duplicate, conflict, quarantine and scoreboard rules. A persistent file-processing record would support restart recovery.
- **Why it is attractive:** The normal workload is modest. A single consumer could reduce runtime dependencies, memory requirements and startup overhead. PostgreSQL already performs much of the write-safety work.
- **Why rejected:** Replacing the working application would require implementing and validating file discovery, recovery, incomplete transfers and equivalent transformation behaviour. The current implementation already meets the measured normal and triple-volume requirements. A Python consumer remains a credible option for a smaller deployment.

### Alternative B: Scheduled batch processing

- **How it would work:** A scheduled process would periodically scan the landing directory and submit available files to PostgreSQL.
- **Why it is attractive:** The existing batch processing functions could be reused with limited additional infrastructure.
- **Why rejected:** Scheduling delay and process startup would consume part of the 30-second freshness allowance. Overlapping executions and interrupted runs would also require additional coordination. The brief requires a continuously running streaming query.

### Alternative C: Increase processing resources immediately

- **How it would work:** Allocate additional CPU and memory to the existing Spark application.
- **Why it is attractive:** Additional resources could reduce processing time if computation or memory pressure is the limiting factor.
- **Why rejected:** Normal and triple-volume demand already meet the target. The current ten-file admission limit and database transfer path also influence throughput. Additional hardware would introduce cost without establishing which constraint it resolves.

## Consequences

- **What this buys:** A tested continuous ingestion path, checkpoint recovery, shared transformation rules and demonstrated capacity at three times normal demand. Re-uploading 2,496 source occurrences preserved raw events and scoreboard counts.
- **What this costs:** Spark requires a JVM, additional memory, checkpoint management and operational knowledge. The existing database transfer also depends on the driver processing records incrementally.
- **What it costs the client if I am wrong:** An unnecessarily complex platform increases operating and maintenance costs. Insufficient capacity leaves Nana working with stale promotional figures. At 500 events per second, 325 of 379 files missed the freshness target despite eventual reconciliation.
- **What would make me revisit this:** Sustained demand approaching 260 events per second, growing outstanding records, repeated freshness alerts, infrastructure cost pressure or evidence that a simpler consumer meets the same correctness and recovery requirements at lower total cost.

## What this survives

**Triple demand.** The application processed 4,837 records across 61 files at approximately three times normal demand. Every file met the freshness target, the worst observed delay was 16.970 seconds and the scoreboard reconciled.

**Higher demand.** At 260 events per second, 3,894 records remained outstanding when generation stopped. At 320 events per second, the worst delay reached 28.914 seconds and 7,078 records remained outstanding. At 440 events per second, the freshness requirement failed. I would review file admission, processing time and database transfer capacity before committing to sustained demand near this range.

**Repeated delivery and interruption.** The application recovered using its existing checkpoint after an unexpected shutdown. A deliberate replay preserved raw event contents, quarantine contents, valid events and published scoreboard values.

**A change to a queue.** The normalisation, event identity, conflict handling, quarantine and transactional scoreboard rules remain applicable. File discovery and file-position tracking would need to be replaced with topic, partition and offset handling. The new source would require its own checkpoint and replay verification.

**When the recommendation changes.** For a new deployment restricted to approximately 26 events per second, I would evaluate a lightweight Python consumer first because the current volume alone does not require distributed processing. For the existing deployment, I would retain the proven implementation through the measured triple-volume workload. At sustained demand approaching 260 events per second, I would require a capacity review. At 440 events per second and above, I would reject the current configuration for the 30-second service requirement.

The alternative Python consumer was evaluated as a design option. Its maximum throughput and the exact comparative crossover have not been measured.