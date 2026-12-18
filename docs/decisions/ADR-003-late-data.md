# ADR-003: Flag events over 30 minutes late and correct their original minute

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

Job 02 found 4,696 complete rows with usable times. Using the filename time as an approximate arrival time, 4,509 were at most one minute old, 164 were over one and up to 30 minutes old, and 23 were older. Four of those 23 exceeded 24 hours. Four purchase-labelled rows were over one and up to 30 minutes old. The clock assumption for this capture is UTC.

## Decision

Use a 30-minute threshold for routine arrivals and mark older eligible events as late corrections. Apply both to their original UTC event minute as soon as they arrive and retain invalid event times in quarantine.

## Alternatives considered

### Alternative A: Close minutes after one minute and discard older events

- **How it would work:** Stop revisiting a minute once its grace period ends.
- **Why it is attractive:** Fewer historical updates and less state to maintain.
- **Why rejected:** The sample includes 187 rows over one minute old, including four purchase-labelled rows. Discarding them risks an understated day.

### Alternative B: Keep every historical minute open in Spark

- **How it would work:** Keep an unbounded running aggregation, admitting events of any age.
- **Why it is attractive:** The same aggregation handles both normal and delayed activity.
- **Why rejected:** State would keep growing on the fixed machine. The retained event records can instead support targeted historical corrections.

## Consequences

- **What this buys:** Exactly 30 minutes remains routine. Above 30 minutes, record the late correction and its affected minute. Four hours late still belongs to the original reporting day. An identical replay makes no additional contribution.
- **What this costs:** Historical counts can change. The operator must check late purchases crossing a day boundary and reopen the affected daily comparison.
- **What it costs the client if I am wrong:** An overly short threshold creates unnecessary reviews. A long one can hide changes to a day Finance has already checked.
- **What would make me revisit this:** More than occasional corrections during promotions, a changed Finance close time, or measured pressure from historical updates.

## What this survives

Compare observed source arrival with event time. Retain eligible events before any stateful aggregation can discard late input. The 30-minute rule governs review and correction, and does not delay publication. If Spark state is bounded by a watermark, use the stored events to repair closed minutes and verify the result.

The 30-second service target runs from landing to query visibility. The filename approximation cannot measure it. Test 30 minutes exactly, just beyond it, a previous-day purchase and a replay of that purchase on the live pipeline. No purchase over 30 minutes appeared in the sample, so this policy still needs that test.
