# Incident post-mortem: Interrupted shopper activity processing

- **Date:** 20 December 2026
- **Environment:** Isolated incident recovery rehearsal
- **Status:** Processing recovered and reconciled
- **Incident owner:** Data Engineer
- **Affected service:** Shopper activity ingestion and minute-level reporting

## Summary

The streaming application was deliberately interrupted during an isolated recovery exercise.

Seven files containing 554 source occurrences had been delivered. The first batch containing 106 records had committed successfully. The remaining 448 source occurrences were subsequently committed under the original streaming query identity.

Recovery preserved the existing database and checkpoint.

All 554 source occurrences were accounted for. Two identical repeats were excluded, leaving 552 distinct accepted events.

The recovered scoreboard contained 472 product views, 66 cart additions and 14 purchases. The published counts matched accepted activity across every category and reporting minute.

## Impact

The interruption delayed the availability of incoming shopper activity.

At the recovery boundary, 448 of the 554 delivered source occurrences remained outstanding. These contained 446 additional accepted events and two identical repeats.

During an equivalent live promotion, Nana could temporarily see understated shopper activity and make decisions before the latest figures became available.

Previously committed activity remained available. The recovered results showed no missing or double-counted activity.

The incident used an isolated database, container, landing directory and checkpoint. The operational database and historical promotion environment remained separate from the rehearsal.

## Detection

The interruption was identified during the controlled exercise by inspecting application progress, committed batches and outstanding deliveries.

The database logs recorded idle transaction timeouts and an unexpected client disconnection with an open transaction during the investigation period.

The retained messages did not establish the precise database statement or application session associated with each connection.

The exact interruption and first detection timestamps were unavailable.

A separate freshness monitoring exercise demonstrated that an outstanding delivery generated an alert at 32.8 seconds of file age, 2.8 seconds beyond the configured threshold. That measurement belongs to the separate alert exercise and cannot establish the detection time of this incident.

## Timeline

All timestamps are UTC on 20 December 2026.

| Time | Observation |
|---|---|
| 07:41:06 | The isolated incident container was created. |
| 07:45:30 | Streaming checkpoint metadata was created. |
| 07:45:49 | The first incident source file landed. |
| 07:46:08 | The seventh source file landed. |
| 07:46:15 | Spark recorded the first processing offset. |
| 07:46:25 | The first database batch recorded 106 source occurrences and Spark recorded completion. |
| 07:51:03 | PostgreSQL recorded a connection termination caused by an idle transaction timeout. |
| 07:51:42 | Spark recorded the second processing offset. |
| 07:51:55 | PostgreSQL recorded another idle transaction timeout. |
| 07:52:12 | PostgreSQL recorded an unexpected client disconnection with an open transaction. |
| 07:53:00 | The isolated incident container started again. |
| 07:53:27 | The second database batch recorded the remaining 448 source occurrences and Spark recorded completion. |

The rehearsal used two Spark CPUs and 4 GiB of container memory.

Approximately 26.7 seconds elapsed between the recorded container restart and the second database batch timestamp.

The two database batch timestamps were approximately seven minutes and two seconds apart. This interval includes processing and investigation time. The available evidence cannot establish the exact duration of the interruption.

## What was in flight

The second batch offset had been recorded before the retained container restart. Its completion was recorded after the restart.

The outstanding processing population consisted of 448 source occurrences that had not been included in the first committed batch.

The retained evidence establishes planned processing progress and subsequent completion. It does not identify the precise database statement executing at interruption.

The database design protects two failure cases.

- If processing stops before commit, the incomplete transaction is rolled back.
- If processing stops after commit but before Spark records completion, the committed batch identity and fingerprint prevent the same batch from being applied twice.

Separate integration tests exercised both transaction failure cases.

## Root cause

The immediate cause was an intentional interruption of the streaming application during the recovery exercise.

The processing service depends on a running application to discover incoming files, classify records, apply database changes and update the scoreboard.

When that application becomes unavailable, completed files remain outstanding until processing resumes.

The retained database and checkpoint allowed recovery without manually reconstructing previously committed records.

## Contributing factors

- Source files can continue arriving independently of the streaming application.
- Outstanding activity remains unavailable to analysts until the corresponding database transaction commits.
- The rehearsal required manual intervention to restore processing.
- The exact application interruption timestamp and active database statement were not captured independently.
- Historical container lifecycle events were unavailable during the later investigation.

These conditions limited the precision of the incident duration and detection measurements.

## Recovery

The recovery procedure was:

1. Preserve the seven delivered source files.
2. Retain the existing streaming checkpoint.
3. Inspect the committed database batch and outstanding source population.
4. Restore the isolated streaming application using the original database and checkpoint.
5. Confirm that the original streaming query identity was retained.
6. Allow the outstanding source occurrences to complete.
7. Reconcile accepted events and published scoreboard counts.
8. Confirm that no delivered files remained outstanding.

The original checkpoint and both committed database batches shared the same query identity.

Recovery required no checkpoint deletion, database recreation or manual record correction.

## Reconciliation

| Measurement | Batch 0 | Batch 1 | Total |
|---|---:|---:|---:|
| Source occurrences | 106 | 448 | 554 |
| New events | 106 | 446 | 552 |
| Duplicate occurrences | 0 | 2 | 2 |
| Conflicting occurrences | 0 | 0 | 0 |
| Quarantined occurrences | 0 | 0 | 0 |
| Unaccounted occurrences | 0 | 0 | 0 |

All 554 source occurrences were accounted for by 552 accepted events and two identical repeated occurrences.

| Verification | Result |
|---|---:|
| Delivered files | 7 |
| Completed files | 7 |
| Outstanding files | 0 |
| Committed batches | 2 |
| Streaming query generations | 1 |
| Stored raw event versions | 552 |
| Accepted events | 552 |
| Distinct accepted identifiers | 552 |
| Product views | 472 |
| Cart additions | 66 |
| Purchases | 14 |
| Total scoreboard activity | 552 |
| Category-minute scoreboard differences | 0 |

The scoreboard was independently reconstructed from accepted shopper activity and compared with the published results in both directions.

No missing or additional category-minute groups were identified.

## Subsequent recovery verification

The same seven source files were subsequently processed in a separate migration rehearsal using a single ingestion batch.

That rehearsal reproduced the original 552 accepted events, 472 views, 66 cart additions and 14 purchases.

A revised aggregation introduced device-level reporting while preserving the original reporting groups when device activity was combined.

The team demonstrated historical reconstruction, reporting switch-over and rollback.

A further controlled delivery contained one new purchase and an identical copy. Processing increased the cumulative source population to 556 occurrences, including three duplicates.

The resulting 553 distinct accepted events contained 472 views, 66 cart additions and 15 purchases.

Both aggregation generations resumed under their original query identities. The revised scoreboard was republished with zero reconciliation differences.

These results provide additional evidence that recovery and reporting changes can preserve accepted activity across different processing generations.

## What went well

- Previously committed processing progress remained available.
- The original streaming checkpoint preserved the query identity.
- Every delivered source occurrence was accounted for.
- Duplicate protection prevented repeated records from inflating activity.
- The recovered scoreboard matched accepted activity at category and minute level.
- Independent rehearsal resources protected the operational environment.
- The subsequent aggregation migration preserved historical activity and accepted an additional purchase exactly once.

## What could be improved

The original rehearsal did not independently capture the exact failure timestamp, detection timestamp or database operation in progress during termination.

The retained container metadata described a subsequent termination after successful recovery. Its exit status could not verify the earlier interruption mechanism.

Interrupting the Spark application during the later migration rehearsal also produced communication errors during shutdown. Subsequent reconciliation confirmed that the intended processing had committed.

Future exercises should record application lifecycle events, active database operations and detection timestamps while the incident is happening.

The controlled migration helper should also be extended before permanent deployment if repeated catch-up cycles or historical withdrawals must be supported.

## Corrective actions

| Action | Owner | Status |
|---|---|---|
| Preserve existing checkpoints during ordinary restart recovery | Data Engineer | Implemented |
| Validate source reconciliation and accepted-event uniqueness after recovery | Data Engineer | Implemented |
| Compare published scoreboard groups with accepted activity | Data Engineer | Implemented |
| Monitor outstanding deliveries independently of ingestion | Data Engineer | Implemented and demonstrated |
| Rehearse historical reconstruction and reporting rollback | Data Engineer | Completed |
| Verify an additional delivery during the migration window | Data Engineer | Completed |
| Capture precise interruption and detection timestamps during the next assessed drill | Data Engineer | Open |
| Capture the active database session and statement at interruption | Database Engineer | Open |
| Review application shutdown behaviour and avoid repeated interruption signals | Data Engineer | Open |
| Test the recovery instructions with a teammate unfamiliar with the implementation | Operations Lead | Open |

## Conclusion

The isolated streaming application recovered with all 554 original source occurrences accounted for. The resulting 552 unique accepted events reconciled with 552 published shopper activities.

A separate migration rehearsal subsequently accounted for 556 source occurrences, including three duplicates, and published 553 accepted activities without changing the original historical population.

The exercises demonstrated recovery using retained checkpoints, transactional writes, duplicate protection and independently verified scoreboard reconstruction.

More precise interruption and detection evidence is required to establish the complete duration and exact database operation associated with the original incident.