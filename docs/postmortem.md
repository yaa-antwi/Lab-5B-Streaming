# Incident Postmortem

## Incident 1: Unexpected Streaming Application Termination

- **Date:** 2026-12-20
- **Environment:** Isolated recovery environment
- **Status:** Recovery successful
- **Owner:** Data Engineer

## What happened

The streaming application was deliberately terminated to simulate an unexpected process failure. At the time of termination, all seven generated files had been delivered, containing 554 source occurrences.

The first batch of 106 source records had committed successfully. The remaining 448 source occurrences had not yet been committed.

The application container exited with code 137.

## Impact

Processing of incoming shopper activity was temporarily interrupted. Previously committed records remained available, and the original streaming environment, database and reporting tables were unaffected.

No previously committed records were lost.

## Root cause

The application was forcibly terminated during the isolated recovery exercise. This was a controlled simulation of an unexpected application failure, not a production incident.

## Recovery

The application was restarted using the existing checkpoint and database. Spark retained its original query identifier and resumed processing the outstanding files.

No checkpoint reset, database recreation or manual record correction was required.

## Reconciliation

| Measurement | Result |
|---|---:|
| Delivered files | 7 |
| Completed files | 7 |
| Outstanding files | 0 |
| Source occurrences | 554 |
| Accepted unique events | 552 |
| Duplicate occurrences | 2 |
| Conflicting records | 0 |
| Quarantined records | 0 |
| Unaccounted records | 0 |
| Scoreboard activity | 552 |
| Scoreboard differences | 0 |
| Committed batches | 2 |

All 554 source occurrences were accounted for. The two duplicate occurrences did not increase the accepted event count or scoreboard totals.

The scoreboard matched the accepted raw events at minute and category level. Spark and PostgreSQL also agreed on the latest committed batch.

## What worked

- Previously committed records remained unchanged.
- The existing checkpoint supported recovery.
- Duplicate protection prevented inflated totals.
- Database and checkpoint progress remained aligned.
- The original database, landing files and checkpoints remained unchanged.

## What could be improved

The exact database operation in progress at the moment of termination was not captured.

The recovery demonstrated complete source-count reconciliation and internal scoreboard consistency. Independent source-payload equivalence was not established during this drill.

## Corrective actions

| Action | Owner |
|---|---|
| Retain the existing checkpoint during recovery | Data Engineer |
| Check file completion and batch alignment after restart | Data Engineer |
| Reconcile source counts and scoreboard totals | Data Engineer |
| Capture the active database operation during future interruption drills | Data Engineer |

## Conclusion

The pipeline recovered successfully from an abrupt termination without losing previously committed data or inflating shopper activity totals.

All seven files were processed, and the recovered scoreboard agreed with the accepted raw events.