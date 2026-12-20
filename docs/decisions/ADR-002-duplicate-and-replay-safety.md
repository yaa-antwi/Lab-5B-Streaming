# ADR-002: Prevent double counting using event identity, payload fingerprints and committed batch history

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana considers double counting a greater risk than delayed reporting. Re-uploading an afternoon's files must not create additional accepted events or inflate the scoreboard.

The initial investigation found 26 additional identical copies across 25 event identifiers. A further 12 identifiers appeared in 24 conflicting records.

One disputed identifier described both a grocery view and a phone accessories purchase worth GHS 2,702.68. Keeping whichever version arrived first would make the purchase count depend on delivery order.

Retries can also occur after a database transaction commits but before Spark records completion in its checkpoint.

The implementation must distinguish repeated delivery, conflicting business activity and an already committed processing batch.

## Decision

I identify event versions using the event identifier and a SHA-256 fingerprint of the original record, and identify committed batches using the streaming query identifier, batch identifier and batch fingerprint. I retain disputed versions for investigation, exclude them from accepted activity and recalculate affected scoreboard periods from accepted events.

## Alternatives considered

### Alternative A: Rely on the Spark checkpoint alone

- **How it would work:** Use checkpoint progress to determine which files have already been processed.
- **Why it is attractive:** Spark maintains source progress and supports restarting an interrupted query.
- **Why rejected:** A renamed re-upload can be discovered as a new file. A new checkpoint can also encounter previously processed activity. Source progress alone cannot establish whether the business event already exists.

### Alternative B: Deduplicate using event identifiers alone

- **How it would work:** Keep the first event received for each identifier and reject later occurrences.
- **Why it is attractive:** A single uniqueness rule is simple and inexpensive.
- **Why rejected:** Two records can share an identifier while describing different activity. Keeping the first would conceal conflicts and make results depend on arrival order.

### Alternative C: Deduplicate using filenames

- **How it would work:** Maintain a list of processed filenames and skip previously recorded names.
- **Why it is attractive:** Entire repeated files could be rejected before processing their contents.
- **Why rejected:** Renamed copies bypass filename checks. Identical events can also appear in different files containing otherwise new activity.

### Alternative D: Keep the latest event version

- **How it would work:** Replace an existing event whenever another version with the same identifier arrives.
- **Why it is attractive:** Genuine corrections could be reflected automatically in the scoreboard.
- **Why rejected:** The feed supplies no authoritative correction sequence. A later delivery may contain an older or incorrect version.

## Consequences

- **What this buys:** Identical deliveries cannot create additional raw event versions. A unique partial index permits only one accepted version of an event identifier. Conflicting identifiers are excluded from accepted activity, and affected scoreboard totals are reconstructed from accepted events.
- **What this costs:** The database stores event fingerprints, disputed versions and committed batch history. Conflict detection requires additional comparisons and may require recalculating previously published scoreboard periods.
- **What it costs the client if I am wrong:** Incorrectly accepting repeated purchases could overstate demand. Excluding genuine activity because of a disputed identifier could understate demand until the source is corrected.
- **What would make me revisit this:** Evidence that event identifiers are reused legitimately, an authoritative correction sequence, frequent conflicts caused by formatting differences or a measured processing bottleneck in duplicate detection.

## What this survives

**Identical re-uploads.** I replayed 32 files containing 2,496 source occurrences across five committed batches.

| Replay outcome | Records |
|---|---:|
| Processed source occurrences before replay | 5,233 |
| Additional source occurrences | 2,496 |
| Identical duplicate occurrences | 2,484 |
| Repeated quarantine occurrences | 12 |
| Additional accepted events | 0 |
| Additional conflicting versions | 0 |
| Processed source occurrences after replay | 7,729 |
| Unaccounted replay occurrences | 0 |

The stored raw events, quarantine contents, accepted events and scoreboard remained unchanged. The scoreboard continued to reconcile against accepted activity.

Rejected records are identified by source-content fingerprint and source-line position. This preserves separate malformed occurrences while preventing an identical file replay from creating additional quarantine entries.

**Conflicts arriving later.** The original six batches recorded 4,657 initially new events. Ten subsequently became disputed, leaving 4,647 eligible events.

One conflicting identifier, `e-acb3cde9d7d40`, included a version with an invalid timestamp. The invalid version entered quarantine and the other version was classified as conflicting. Neither contributed to the scoreboard.

The final reconciliation accounted for 4,647 eligible events, 23 conflicting raw versions, 26 additional identical copies and 22 quarantined records. Together these accounted for all 4,718 original source occurrences.

**Interrupted processing.** An identical retry of a committed query and batch identifier is recognised through the recorded batch fingerprint. Reusing the same batch identity with different source contents raises an error. Event-level protection remains applicable when processing starts under a new query identity.

**Triple demand.** The triple-demand benchmark retained unique accepted event identifiers and produced zero scoreboard differences across 4,837 source occurrences.

**A queue replacing the folder.** Event identifiers, payload comparison and scoreboard reconstruction remain applicable. Queue topic, partition and offset information would replace file-based source positions. Re-publishing an event at a new offset would still require business-level duplicate protection.