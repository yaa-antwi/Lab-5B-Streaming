# ADR-002: Prevent double counting using event identity, payload fingerprints and a committed batch ledger

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Kloud Kart receives shopper activity through CSV files that can contain identical event duplicates, conflicting event versions and malformed records. The same file may also be delivered more than once or delivered under a different filename.

The original 60-file investigation identified 26 additional identical event occurrences and 24 conflicting records associated with 12 disputed event identifiers.

One disputed identifier represented both a grocery view and a phone accessories purchase worth GHS 2,702.68. Keeping the first or last version changed whether that purchase appeared in the reported figures.

Application interruptions introduce another risk. PostgreSQL may successfully commit a batch before Spark records its completion in the checkpoint. Restarting the application could therefore submit an already committed batch.

The pipeline must account for every source occurrence while preventing repeated delivery, conflicting records and application recovery from inflating shopper activity.

## Decision

Use event identifiers and SHA-256 payload fingerprints to distinguish identical duplicates from conflicting event versions, and identify committed batches using their query identifier, batch identifier and batch fingerprint. Retain conflicting versions for investigation, exclude them from accepted activity and recalculate affected scoreboard periods from accepted raw events.

## Alternatives considered

### Alternative A: Rely on the Spark checkpoint alone

- **How it would work:** Use Spark's checkpoint to track processed files and completed streaming batches.
- **Why it is attractive:** It uses the existing streaming recovery mechanism and requires less database logic.
- **Why rejected:** A checkpoint does not prevent identical event records appearing in different files. It also cannot independently guarantee that external database changes are applied only once when an interruption occurs between database commit and checkpoint completion.

### Alternative B: Deduplicate using event identifiers alone

- **How it would work:** Retain the first occurrence of each event identifier and ignore subsequent occurrences.
- **Why it is attractive:** It requires a simple uniqueness constraint and limited additional storage.
- **Why rejected:** It cannot distinguish an identical duplicate from a conflicting event version. Silently retaining the first occurrence could leave incorrect shopper activity in the scoreboard.

### Alternative C: Deduplicate using filenames

- **How it would work:** Maintain a record of processed filenames and reject files that have already been processed.
- **Why it is attractive:** It is straightforward to implement and can prevent some repeated file deliveries.
- **Why rejected:** Identical content can arrive under different filenames. Duplicate events can also appear in otherwise different files. Filename tracking alone cannot establish event uniqueness or protect against committed batch retries.

### Alternative D: Retain the latest version of each event

- **How it would work:** Replace an existing event whenever another record with the same identifier arrives.
- **Why it is attractive:** It maintains one current version of each event and could support legitimate source corrections.
- **Why rejected:** Arrival order does not establish which conflicting version is correct. The supplied feed does not provide an authoritative correction sequence. Automatically accepting the latest arrival could introduce incorrect activity or remove legitimate purchases.

## Consequences

- **What this buys:** The combination of event_id and payload_hash prevents identical event versions from being stored repeatedly. A database uniqueness constraint prevents multiple accepted versions of the same event identifier. Conflicting versions remain available for investigation, and previously accepted contributions are removed when conflicts are discovered. Quarantined records are identified by source file content fingerprint and physical line number, preventing repeated storage when identical files are replayed. The committed batch ledger protects against repeated batch application and accounts for new, duplicate, conflicting and quarantined occurrences.
- **What this costs:** Fingerprint calculation, database indexes and batch reconciliation introduce additional processing and storage requirements. Conflicting versions and quarantined records must be retained for investigation. Discovering a conflict may require recalculation of an earlier scoreboard period. Exact payload fingerprints also distinguish records with different formatting, even when their intended business meaning may be equivalent.
- **What it costs the client if I am wrong:** Duplicate purchases could make a promotion appear more successful than it actually was. Incorrectly accepting conflicting events could assign activity to the wrong category or reporting period. Incorrectly excluding legitimate events could understate demand. Excessive duplicate detection overhead could also delay scoreboard updates beyond the required freshness target.
- **What would make me revisit this:** Evidence that event identifiers are not globally unique, introduction of an authoritative correction sequence, frequent conflicts caused only by formatting differences, excessive investigation workload or measured evidence that duplicate detection is a significant processing bottleneck. Any revised strategy must continue to reconcile every source occurrence and prevent repeated activity from inflating reported totals.

## What this survives

**Identical event duplicates.** Earlier integrity checks covered repeated events within and across batches. Identical duplicates contribute to source reconciliation but do not create additional accepted events or scoreboard activity.

**Repeated file delivery.** Re-uploading 2,496 source occurrences preserved raw event contents, quarantine contents, valid events and published scoreboard values. Renaming an identical file does not bypass event-level duplicate protection.

**Conflicting event versions.** Earlier integrity checks covered conflicts within the same batch, conflicts across batches and conflicting versions arriving in reverse order. When an accepted event becomes disputed, its contribution is removed from the affected scoreboard period.

**Repeated malformed records.** Earlier integrity checks covered repeated delivery of malformed records and separate malformed occurrences. The source content fingerprint and physical line number distinguish repeated storage attempts from separate physical records.

**Committed batch retries.** An identical previously committed batch is recognised without applying its database effects again. Reusing a committed batch identifier with different content is rejected.

**Abrupt interruption and recovery.** The isolated recovery drill accounted for all 554 source occurrences across two committed batches. Two duplicate occurrences were excluded, leaving 552 unique accepted events. The scoreboard contained 552 activities with zero differences against accepted raw events.

**Increased demand.** All seven load workloads preserved accepted event uniqueness, accounted for every generated source record and produced zero scoreboard differences, including workloads that exceeded the freshness target.

The correct version of a conflicting event cannot be established from arrival order or payload fingerprints alone. Authoritative source information remains necessary to resolve disputed activity.