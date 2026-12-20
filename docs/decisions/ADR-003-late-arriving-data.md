# ADR-003: Retain valid late-arriving events and recalculate affected scoreboard periods

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Shopper activity can arrive after the minute or business day in which it occurred. Nana needs current figures during promotions and reliable purchase counts when reviewing a completed day.

The initial investigation compared event timestamps with the modification times of the files carrying them.

| Event age threshold | Older eligible events | Older purchases |
|---|---:|---:|
| 30 seconds | 168 | 4 |
| 5 minutes | 157 | 3 |
| 15 minutes | 100 | 2 |
| 30 minutes | 22 | 0 |
| 1 hour | 22 | 0 |
| 24 hours | 4 | 0 |

The oldest eligible event was approximately 30 hours old. Four views belonged to the previous business day.

Rejecting events more than 30 seconds old would have removed four purchases. Assigning delayed activity to its arrival date would have placed four views in the wrong business day.

The 30-second freshness target measures processing after a file lands. Event lateness measures how long the shopper activity took to reach the pipeline.

## Decision

I retain otherwise valid events regardless of their arrival delay, convert supported timestamps to UTC and classify events arriving more than 30 minutes after their event time as late. I recalculate affected category and minute totals from accepted raw events within the same transaction that applies the incoming batch.

## Alternatives considered

### Alternative A: Discard events more than 30 minutes late

- **How it would work:** Reject events whose arrival delay exceeds the chosen threshold.
- **Why it is attractive:** Historical scoreboard periods would become more stable, and fewer older periods would require recalculation.
- **Why rejected:** The original sample contained 22 eligible events beyond this threshold. Future delayed deliveries could also contain genuine purchases. Discarding them would make daily activity incomplete.

### Alternative B: Assign activity to its arrival time

- **How it would work:** Group each event using the time its source file reached the landing directory.
- **Why it is attractive:** Processing would follow delivery order, and the application would mainly update recent reporting periods.
- **Why rejected:** Delayed activity could appear in the wrong promotion minute or business day. Re-uploaded historical activity could also distort current demand.

### Alternative C: Rebuild the entire scoreboard whenever late data arrives

- **How it would work:** Recalculate all category and minute totals from the complete accepted event history after each batch containing late activity.
- **Why it is attractive:** Rebuilding from accepted history provides a straightforward consistency check.
- **Why rejected:** Processing cost would increase with historical data volume, even when only one category and minute required correction.

### Alternative D: Maintain stateful Spark aggregation with a watermark

- **How it would work:** Use event-time windows and a watermark to limit the aggregation state retained by Spark.
- **Why it is attractive:** This can bound streaming state and support continuous windowed aggregation.
- **Why rejected:** Events arriving after the relevant state has been removed would require a separate historical correction mechanism. PostgreSQL already retains the accepted event history needed to recalculate affected periods.

## Consequences

- **What this buys:** Valid delayed activity contributes to its original reporting period. The 30-minute threshold identifies unusually delayed events without removing legitimate activity. Previously published minutes can be corrected when late records or conflicting versions arrive.
- **What this costs:** Historical records must remain available for recalculation. Previously published figures may change, and batches containing activity across many reporting periods can require additional database work.
- **What it costs the client if I am wrong:** Incorrect event-time interpretation could assign purchases to the wrong promotion or business day. Excessive recalculation could delay current activity, while unexplained changes to historical figures could reduce Finance's confidence.
- **What would make me revisit this:** A formal Finance closing policy, an agreed maximum delivery delay, a change in business-day boundaries, increasing event retention costs or measured freshness failures caused by historical recalculation.

## What this survives

**Delayed and out-of-order delivery.** The application uses event time to establish the reporting minute. Valid events arriving later can update an existing minute, including a minute belonging to a previous business day.

The integration tests covered a late purchase from the previous business day and the correction of an existing scoreboard minute.

**Threshold selection.** The 30-minute threshold separated 22 unusually delayed events in the original investigation. No eligible purchase in that sample exceeded it. A shorter 15-minute threshold would have classified 100 events, including two purchases, as late.

The threshold provides an operational classification. It does not close a business day or prevent future corrections.

**Triple demand.** The original triple-demand workload achieved a worst observed freshness of 16.970 seconds on two CPUs and 4 GiB of Spark container memory. The scoreboard reconciled against accepted events.

**A queue replacing the folder.** The event-time rules and affected-period recalculation remain applicable. A reliable queue arrival timestamp would replace the current file modification time used to calculate delivery delay.

**Finance reconciliation.** The original investigation retained 126 eligible purchase events. Of these, 124 had usable monetary values totalling GHS 288,714.25. Exact agreement with Finance remains unconfirmed because an independent control total for the corresponding business day was unavailable.