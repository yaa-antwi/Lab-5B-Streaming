# ADR-006: Retain folder ingestion and support a queue through the same streaming job

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs shopper activity to become queryable within 30 seconds.
Traffic is expected to roughly triple within a year. She also wants
to avoid paying for a complete rewrite if the delivery mechanism changes.

Folder ingestion met the freshness target across ten measured files.
Median latency was 2.130 seconds and the worst was 2.645 seconds.
The load test also met the target at the tested triple-volume workload.

A queue could support additional consumers, independent replay and
parallel delivery. It would introduce another service to operate,
monitor and recover.

I tested the swap using the supplied event generator and a single
Redpanda broker with three partitions, one replica and seven days
of configured retention.

## Decision

I will retain folder ingestion for the current workload and keep Kafka
as an alternative source in the same streaming application. I will
reuse the existing validation, event classification, transactional
writes and scoreboard reconciliation for both sources.

## Alternatives considered

### Alternative A: Replace folder ingestion with Kafka immediately

- **How it would work:** Publish each shopper event to a topic and have the streaming application consume it continuously.
- **Why it is attractive:** Multiple consumers can read the feed independently, and retained messages can be replayed without copying files.
- **Why rejected:** The existing folder feed meets the measured freshness requirement. The current workload does not justify the additional operating and recovery responsibilities.

### Alternative B: Build a separate Kafka application

- **How it would work:** Maintain independent ingestion, validation and database processing code for queue messages.
- **Why it is attractive:** Each application could be developed and deployed separately.
- **Why rejected:** Two implementations could apply different duplicate, conflict and late-arrival rules. Nana could receive different counts depending on the delivery mechanism.

### Alternative C: Keep only folder ingestion

- **How it would work:** Continue reading completed CSV files and postpone all queue integration until it becomes necessary.
- **Why it is attractive:** It has the lowest immediate implementation and operating cost.
- **Why rejected:** It leaves the future migration cost untested. Demonstrating the alternative now establishes which parts can be reused.

## Consequences

- **What this buys:** Both sources share one processing implementation. A future change in delivery does not require rebuilding the event history, quarantine rules or scoreboard logic.
- **What this costs:** The application maintains two source adapters and separate checkpoints. Running a queue also requires broker monitoring, storage planning and recovery procedures.
- **What it costs the client if I am wrong:** Moving too early increases operating costs without improving decisions. Moving too late could leave Nana with delayed figures during promotions. Losing retained messages before recovery could leave gaps in the scoreboard.
- **What would make me revisit this:** Repeated freshness breaches caused by file delivery, several independent consumers requiring the same events, or a demonstrated need for replay that the folder feed cannot support efficiently.

## What this survives

### Source changes

The folder source reads completed CSV files. The Kafka source reads
one UTF-8 CSV record per message and preserves the original batch
filename from the message header.

The source adapter changes how records enter the application. Both
sources retain the shared CSV parser, event normalisation, 30-minute
late-arrival classification, PostgreSQL batch transaction and
scoreboard reconciliation.

Kafka delivery identity uses the topic, partition and offset.
Business-event duplicate detection continues to use the event
identifier and payload comparison.

The generator does not supply an original CSV line number with each
message. The queue adapter therefore uses the batch filename and raw
record content to recognise repeated malformed payloads. Identical
malformed occurrences within the same batch cannot always be
distinguished from a replay.

### Offsets, consumer groups and recovery

An offset identifies a message's position within a partition.

Spark records processing progress in its checkpoint. The folder
and Kafka sources use separate checkpoint locations, and each
Kafka topic has its own checkpoint.

The application allows Spark to manage its consumer group. It does
not configure a shared consumer-group identifier or rely on
broker-committed consumer offsets to resume processing.

A restart with the existing checkpoint resumes from recorded
progress. A new query without that checkpoint starts from the
earliest available offsets under the configured starting policy.

Re-reading retained messages is safe for accepted event counts
because the database checks event identities and payloads.
A replay still increases source occurrence counts.

If a checkpoint is lost, first establish which offsets remain
available and reconcile them against committed database records.
Recover missing history from an independent retained source where
necessary. Replaying available messages cannot restore messages
that have already expired.

### Partitions and ordering

The topic has three partitions. The generator uses the session
identifier as the message key when available.

Messages with the same key normally reach the same partition while
the partition count and partitioning strategy remain unchanged.
Ordering is preserved within a partition. There is no guaranteed
ordering across the whole topic.

Events without a session identifier do not have the same ordering
guarantee.

Three partitions provide opportunities for parallel reading.
Actual throughput also depends on available processing resources,
event distribution and database write capacity.

Increasing the partition count can change how keys are distributed.
It does not guarantee a proportional increase in throughput.

### Retention and availability

The topic uses a delete cleanup policy and a configured retention
period of seven days, equivalent to 604,800,000 milliseconds.

Seven days provides a recovery window for short interruptions and
investigation. Older records become eligible for removal under the
broker's retention policy.

The rehearsal used one broker and one replica. Losing that broker's
storage could remove the retained messages. A production migration
would require a separate availability and recovery decision,
including replication and an independent recovery source.

The application fails visibly when required offsets are unavailable.

### Measured replay and restart results

Four generated batches delivered 344 messages. The application
committed 106 records in the first data batch and 238 in the second.

I interrupted the application after the transactions committed and
restarted it with the existing checkpoint. The query identity
remained unchanged, the execution identity changed and no additional
source records were committed before replay.

I captured the original messages and re-uploaded them through the
supplied generator. The checkpoint advanced from commit 2 to commit 3.

| Measure | Initial ingestion | After replay |
|---|---:|---:|
| Source occurrences | 344 | 688 |
| New events | 344 | 344 |
| Duplicate occurrences | 0 | 344 |
| Conflicting occurrences | 0 | 0 |
| Stored raw event versions | 344 | 344 |
| Accepted events | 344 | 344 |
| Unique accepted identifiers | 344 | 344 |
| Views | 291 | 291 |
| Cart additions | 43 | 43 |
| Purchases | 10 | 10 |
| Scoreboard groups | 17 | 17 |
| Scoreboard differences | 0 | 0 |

The final partition high watermarks were 285, 215 and 188.
Together they account for all 688 published messages.

The raw events, accepted events, stored scoreboard and published
scoreboard retained identical contents after replay.

No malformed records occurred in this queue workload. The queue
exercise therefore demonstrated duplicate safety for the delivered
events. The separate folder and database tests cover malformed
record handling.

### Tripling and recommendation

The shared validation, event identity rules and transactional
database writes remain applicable at triple volume. The folder
load test met the freshness target at approximately 79 events
per second.

The queue exercise established ingestion and recovery correctness.
It did not establish a higher throughput ceiling or a latency
advantage over folder delivery.

The current freshness monitor follows landed files. A production
queue migration would also require monitoring message age,
unprocessed offsets and database visibility.

**Recommendation dated 2026-12-20:** Retain folder ingestion for
the current workload. Reassess the queue when measured delivery
delays threaten the 30-second target or additional consumers need
independent access to the feed. Before switching, measure queue
latency under representative load and establish broker recovery
and monitoring arrangements.