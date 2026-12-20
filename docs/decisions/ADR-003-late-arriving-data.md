# ADR-003: Retain valid late-arriving events and recalculate affected scoreboard periods

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Kloud Kart receives shopper activity through CSV files that may arrive after the reporting minute or business day in which the shopper acted.

The original 60-file investigation identified 168 eligible events more than 30 seconds old, including four purchases. Twenty-two events were more than 30 minutes old, and four views belonged to the previous business day. The oldest event was approximately 30 hours old.

Rejecting events older than 30 seconds would have removed four purchases from the reported activity. Assigning events to their arrival date would have moved four views into the wrong business day.

Nana's requirement for incoming files to become queryable within 30 seconds is a processing freshness requirement, not a maximum acceptable event age.

The pipeline must preserve legitimate delayed activity, assign events to their correct reporting periods and support daily purchase reconciliation without unnecessarily rebuilding the entire scoreboard.

## Decision

Retain otherwise valid events regardless of arrival delay, normalise supported timestamps to UTC and classify events arriving more than 30 minutes after their event time as late. Recalculate affected minute and category totals from accepted raw events within the same transaction that stores the incoming batch.

## Alternatives considered

### Alternative A: Discard events arriving more than 30 minutes late

- **How it would work:** Reject events whose recorded arrival delay exceeds the configured 30-minute threshold.
- **Why it is attractive:** It limits changes to previously reported periods and reduces historical recalculation.
- **Why rejected:** Legitimate shopper activity would be permanently excluded. Future delayed purchases could be omitted from daily totals, making reconciliation with Finance more difficult. No supplied business policy authorises this exclusion.

### Alternative B: Assign events to their arrival time

- **How it would work:** Use the file landing timestamp to determine the reporting minute and business date.
- **Why it is attractive:** Delayed events would contribute to current reporting periods, reducing the need to correct earlier totals.
- **Why rejected:** Arrival time does not represent when the shopper performed the activity. Purchases made before midnight could appear in the following day's figures, and delayed promotion activity could be assigned outside its original promotion period.

### Alternative C: Rebuild the entire scoreboard whenever late data arrives

- **How it would work:** Recalculate all scoreboard periods from accepted raw events whenever a batch contains delayed activity.
- **Why it is attractive:** The complete scoreboard would be reconstructed directly from the current accepted event history.
- **Why rejected:** Unaffected reporting periods would be recalculated unnecessarily. Processing costs would increase as event history grows, potentially delaying newly arriving files beyond the 30-second freshness target.

### Alternative D: Maintain stateful Spark aggregation with an event-time watermark

- **How it would work:** Maintain minute and category aggregation state inside Spark and use a watermark to manage how long reporting windows remain open.
- **Why it is attractive:** Spark provides built-in event-time aggregation and state management capabilities.
- **Why rejected:** The current requirements can be supported through targeted PostgreSQL recalculation without introducing additional streaming aggregation state. A watermark-based design would also require an explicit policy for events arriving after their aggregation state has been removed.

## Consequences

- **What this buys:** Valid delayed events remain available for reporting and contribute to the periods in which the shopper activities occurred. Previously reported totals can be corrected without rebuilding unaffected scoreboard periods. The event_ts, landed_at and ingested_at fields distinguish shopper activity time, file arrival time and database ingestion time. The is_late field identifies delayed events without automatically excluding them. Invalid event timestamps are quarantined rather than assigned to an unsupported reporting period.
- **What this costs:** Previously reported totals can change following delayed delivery. PostgreSQL must retain sufficient accepted event history to recalculate affected reporting periods. Batches containing events spread across many reporting periods may require additional processing. Finance and Operations also need an agreed business-day closing and correction policy if daily totals are expected to remain fixed after publication.
- **What it costs the client if I am wrong:** Incorrect timestamp interpretation could assign purchases to the wrong business day or promotion period. Discarding legitimate delayed activity could understate demand. Incorrect recalculation could produce inconsistent reporting figures, while excessive historical recalculation could delay current activity. Unexplained changes to previously published totals could reduce confidence in the reporting system.
- **What would make me revisit this:** Introduction of a formal Finance closing policy, an agreed maximum event delivery delay, repeated freshness breaches caused by historical recalculation, increasing event retention costs or expansion into markets with different business-day boundaries. Any revised approach must preserve source reconciliation, duplicate protection and accurate event-time reporting.

## What this survives

**Events arriving after the late-arrival threshold.** The original investigation identified 22 eligible events more than 30 minutes old. The implemented policy classifies delayed events without automatically discarding otherwise valid activity.

**Events crossing business days.** Four views in the original investigation belonged to the previous business day. Earlier integrity checks confirmed that valid previous-day events contribute to their original reporting periods rather than their arrival date.

**Corrections to existing scoreboard periods.** Earlier integrity checks confirmed that delayed events can update previously calculated scoreboard minutes. Recalculation uses accepted raw events rather than blindly adding incoming batch totals.

**Repeated and conflicting late events.** The same event identity and conflict handling rules apply regardless of arrival delay. Identical duplicates do not increase activity, and conflicting versions can require previously accepted contributions to be withdrawn.

**Invalid event timestamps.** The original investigation identified 12 structurally complete records with unusable timestamps. One overlapped with a conflicting identifier, leaving 11 additional exceptions in the investigation reconciliation. Records without usable event times are excluded from the scoreboard because their correct reporting periods cannot be established.

**Normal and triple demand.** The warm freshness measurement achieved a worst observation of 2.645 seconds. The triple-volume workload achieved a worst freshness of 16.970 seconds while preserving source reconciliation and scoreboard consistency.

**Daily purchase reconciliation.** The original investigation retained 126 eligible purchase events, including 124 with calculable amounts totalling GHS 288,714.25. The late-data policy preserves the ability to include valid delayed purchases in their original business days.

Exact agreement with Finance remains unconfirmed because an independent comparable Finance total was not supplied. The 30-minute threshold is an operational classification decision, not a Finance closing policy.