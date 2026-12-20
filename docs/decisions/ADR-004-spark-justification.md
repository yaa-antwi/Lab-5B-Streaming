# ADR-004: Is Spark justified at this volume?

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs shopper activity to become queryable within 30 seconds. She also wants to avoid paying for processing capacity that Kloud Kart does not need.

The original 60-file investigation contained 4,718 source records. At the configured delivery interval of three seconds per file, this represents approximately 26.21 events per second.

I used 26 requested events per second for normal demand and 79 for approximately triple demand.

The implementation must also preserve malformed records, prevent repeated deliveries from inflating counts, handle conflicting event versions and late arrivals, and recover after interruptions.

I tested Spark 4.1.3 locally with two CPUs, 4 GiB container memory and 2 GiB driver memory. Each benchmark workload requested 60 seconds of generation and used a separate database, landing directory, checkpoint and streaming application.

| Requested events/s | Achieved events/s | Median freshness | p95 freshness | Worst freshness | Target met? |
|---:|---:|---:|---:|---:|---|
| 26 | 25.71 | 4.891 s | 13.028 s | 13.163 s | Yes |
| 79 | 77.59 | 5.148 s | 15.111 s | 16.970 s | Yes |
| 130 | 128.38 | 6.141 s | 13.052 s | 15.511 s | Yes |
| 260 | 259.19 | 15.908 s | 18.346 s | 21.183 s | Yes |
| 320 | 317.56 | 21.310 s | 26.874 s | 28.914 s | Yes |
| 440 | 437.64 | 32.753 s | 52.971 s | 55.497 s | No |
| 500 | 494.05 | 48.406 s | 73.478 s | 75.842 s | No |

All seven workloads accounted for their generated source records and produced zero scoreboard differences after processing completed.

The highest passing workload was 320 requested events per second. At 440 requested events per second, 193 of 334 files exceeded the freshness target. At 500, 325 of 379 files exceeded it.

Outstanding work increased before the freshness requirement failed.

| Requested events/s | End-to-end events/s | Outstanding records at delivery end |
|---:|---:|---:|
| 26 | 25.29 | 0 |
| 79 | 74.70 | 312 |
| 130 | 120.93 | 348 |
| 260 | 198.22 | 3,894 |
| 320 | 214.40 | 7,078 |
| 440 | 229.59 | 14,125 |
| 500 | 222.77 | 19,543 |

I completed two additional resource-monitoring runs using the same Spark allocation.

| Measurement | Normal demand | Triple demand |
|---|---:|---:|
| Requested events/s | 26 | 79 |
| Achieved generator events/s | 25.88 | 78.06 |
| End-to-end events/s | 24.32 | 73.26 |
| Worst freshness | 24.298 s | 21.103 s |
| Mean Spark CPU allocation used | 82.13% | 73.61% |
| Peak sampled Spark memory | 1,148.93 MiB | 1,337.34 MiB |
| Resource samples | 23 | 23 |
| Final outstanding records | 0 | 0 |
| Scoreboard differences | 0 | 0 |

Both additional workloads met the freshness requirement. The measurements show substantial CPU use with memory remaining available under the tested conditions.

The resource-monitoring runs were separate executions. Their freshness measurements differ from the original benchmark because processing conditions and measurement overhead can vary between runs.

## Decision

I will retain the existing Spark Structured Streaming implementation and PostgreSQL transaction design for normal and approximately triple demand without increasing the current resource allocation. I will review processing capacity before accepting sustained workloads approaching 260 events per second and reject the current configuration for workloads at the demonstrated 440 events per second failure point.

## Alternatives considered

### Alternative A: Continuous Python file consumer with PostgreSQL

- **How it would work:** A continuously running Python process would discover completed files, parse and validate records, transfer them using PostgreSQL COPY and reuse the existing transaction, duplicate protection, quarantine and scoreboard logic. It would maintain durable processing progress for recovery.
- **Why it is attractive:** At approximately 26 events per second, the individual files are small. A lightweight consumer could reduce runtime dependencies, startup overhead and operational complexity. Batched database writes could also make this approach practical at approximately triple demand.
- **Why rejected:** Replacing the existing implementation would require building and verifying equivalent file discovery, recovery, transformation and replay behaviour. The current application already meets the measured normal and triple-demand requirements. The alternative's comparative throughput, memory consumption and recovery performance have not been measured.

### Alternative B: Poll the landing folder every minute

- **How it would work:** A scheduled process would inspect the landing directory once per minute and process newly discovered files.
- **Why it is attractive:** The implementation would be straightforward to schedule and maintain.
- **Why rejected:** A file arriving immediately after a scheduled check could wait almost 60 seconds before processing begins. This already exceeds Nana's 30-second requirement.

### Alternative C: Introduce a message broker immediately

- **How it would work:** Publish shopper events to a queue and consume them through a streaming application.
- **Why it is attractive:** A queue could support independent consumers, retained messages and controlled replay.
- **Why rejected:** The current measurements do not establish a need for additional messaging infrastructure. A broker would introduce operating and recovery responsibilities while leaving database processing and duplicate protection necessary.

### Alternative D: Increase processing resources immediately

- **How it would work:** Allocate additional CPU or memory to the existing streaming application.
- **Why it is attractive:** Additional resources could improve processing headroom under higher demand.
- **Why rejected:** The existing allocation met the normal and triple-demand targets. The experiments did not isolate the contribution of file admission, parsing, driver transfer and database processing to the higher-rate failures. Increasing resources without identifying the constraint could introduce unnecessary cost.

## Consequences

- **What this buys:** A working continuous ingestion application with checkpoint recovery, tested duplicate protection, transactional scoreboard updates and demonstrated short-duration performance at approximately triple demand.
- **What this costs:** Spark requires a JVM, memory allocation, checkpoint management and operational knowledge. Records also pass through the driver before database application. A simpler consumer could require fewer resources at the current volume.
- **What it costs the client if I am wrong:** An unnecessarily complex implementation increases maintenance costs. Insufficient processing capacity leaves Nana working with outdated promotion figures. At 500 requested events per second, 325 of 379 files missed the freshness target.
- **What would make me revisit this:** Sustained demand approaching 260 events per second, growing outstanding work, repeated freshness breaches, increased infrastructure costs or evidence that a simpler consumer delivers equivalent correctness and recovery at lower total cost.

## What this survives

**Today's demand.** The existing implementation met the freshness and correctness requirements at approximately 26 events per second. For a new deployment at this volume, I would evaluate a lightweight continuous Python consumer first because the current volume alone does not establish a need for distributed processing.

**Triple demand.** Both measured triple-demand workloads met the 30-second requirement using the existing two CPUs and 4 GiB of Spark container memory. I would retain the current allocation without purchasing additional capacity.

**Higher demand.** At 260 requested events per second, 3,894 source occurrences remained outstanding when delivery ended. At 320, the worst freshness reached 28.914 seconds and 7,078 records remained outstanding.

I would require a capacity review before accepting sustained demand approaching 260 events per second. At 440 requested events per second, the measured workload failed the freshness requirement, changing my recommendation from retaining the current configuration to investigating and correcting the processing constraint before deployment at that rate.

The short-duration passing and failing measurements place the observed freshness boundary between 320 and 440 requested events per second. They do not establish a sustainable maximum or an exact crossover point between Spark and a simpler consumer.

**A queue replacing the folder.** Spark can retain its streaming execution model, while the source reader and progress tracking would change. The existing parsing, event identity, transaction and scoreboard rules remain relevant. A queue would not automatically remove the measured processing constraint.

**Verdict.** Spark is justified for retaining the existing tested implementation. Current demand alone does not justify purchasing a larger cluster or introducing additional infrastructure.