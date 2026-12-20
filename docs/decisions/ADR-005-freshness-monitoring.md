# ADR-005: Monitor outstanding file deliveries independently of the streaming application

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana needs the operations team to know when incoming shopper activity is delayed beyond 30 seconds.

The streaming application can stop while files continue arriving. The feed can also remain idle without any processing failure.

Monitoring only the latest database commit could generate unnecessary alerts during quiet periods. Monitoring only stored event filenames could incorrectly identify completed re-uploads as outstanding because duplicate protection prevents additional raw event versions from being stored.

The early replay investigation demonstrated this problem. The landing directory contained 107 files, while only 75 distinct source filenames appeared across the raw event and quarantine tables.

An independent comparison of landing files, committed Spark source progress and PostgreSQL batch history accounted for all 107 files, including 32 replayed files.

## Decision

I run an independent monitor every five seconds to compare landed files with committed Spark file-source progress and PostgreSQL batch history. I send an email when an outstanding file exceeds 30 seconds, repeat the notification every five minutes while the incident remains unresolved and send a recovery notification when no overdue files remain.

## Alternatives considered

### Alternative A: Monitor time since the last database commit

- **How it would work:** Raise an alert whenever the latest committed batch is more than 30 seconds old.
- **Why it is attractive:** The check requires a simple database query.
- **Why rejected:** A quiet feed can legitimately produce no commits. This would generate unnecessary alerts even when every delivered file had completed processing.

### Alternative B: Monitor the newest shopper event timestamp

- **How it would work:** Compare the latest recorded shopper event time with the current time.
- **Why it is attractive:** It provides a simple indication of recent shopper activity.
- **Why rejected:** Late and replayed events can carry old timestamps even when processing is healthy. A newly received event could also conceal an older outstanding file.

### Alternative C: Compare landing filenames with stored event filenames

- **How it would work:** Identify files that do not appear in the raw event and quarantine tables.
- **Why it is attractive:** It is straightforward to implement using existing tables.
- **Why rejected:** Successfully replayed files may create no new stored records. The original investigation found 32 such file deliveries, which would have produced false outstanding-file alerts.

### Alternative D: Send alerts from the streaming application

- **How it would work:** Add freshness checks and email delivery to the streaming job.
- **Why it is attractive:** The application already has access to batch processing information.
- **Why rejected:** A stopped or failed application cannot reliably report its own failure. An independent process can continue inspecting outstanding files.

### Alternative E: Maintain another file completion table

- **How it would work:** Record each processed file in a dedicated PostgreSQL table and compare that table with physical arrivals.
- **Why it is attractive:** File completion would be directly queryable without inspecting checkpoint metadata.
- **Why rejected:** The current implementation already records committed source progress and database batch completion. Maintaining another completion record would introduce additional writes and consistency checks.

## Consequences

- **What this buys:** The monitor detects outstanding deliveries even when the streaming application stops. It distinguishes an idle feed from delayed processing and recognises completed replay files that produced no additional stored events.
- **What this costs:** The monitor reads landing-file metadata, Spark checkpoint information and PostgreSQL batch history. It also requires email delivery, incident-state storage and maintenance if the checkpoint format changes.
- **What it costs the client if I am wrong:** A missed alert could leave Nana making decisions from delayed shopper activity. Frequent false alerts could cause operations staff to ignore genuine incidents. An incorrect recovery notification could conceal outstanding work.
- **What would make me revisit this:** Increasing checkpoint inspection time, removal of historical landing files, changes to the checkpoint format, a requirement for durable incident history, unreliable file modification timestamps or migration to a queue.

## What this survives

**Normal operation and idle periods.** The monitor checks whether delivered files remain outstanding. During the idle-feed test, no additional files arrived and no unnecessary email was generated after waiting beyond the freshness threshold.

**Threshold and notification behaviour.** The 30-second threshold follows Nana's freshness requirement. A five-second inspection interval limits the normal delay between a threshold breach and its next inspection while avoiding continuous polling.

A five-minute reminder interval keeps an unresolved incident visible without sending a new message every minute during a promotion.

**Demonstrated interruption.** I paused processing while the monitor continued running and delivered an additional file containing 116 source occurrences.

The experiment used the existing Spark allocation of two CPUs and 4 GiB container memory.

| UTC time on 20 December 2026 | Observation |
|---|---|
| 06:58:21 | All 107 existing landing files were complete |
| 07:01:46 | One additional file was outstanding |
| 07:02:16 | Alert sent when the oldest outstanding file reached 32.8 seconds |
| 07:06:10 | Streaming application restart began |
| 07:06:32 | Recovery notification sent after all 108 files were complete |
| 07:06:37 | Monitor confirmed the feed was current |

The alert and recovery notifications were delivered through Mailpit under the same incident identifier.

The monitor recorded an incident duration of 255.2 seconds. Recovery occurred before the five-minute reminder interval elapsed, so the reminder delivery path was not exercised during this incident.

The recovered batch contained 113 new events and three quarantined occurrences. All 116 source occurrences reconciled.

The final database contained 8,503 processed source occurrences across 24 committed batches. The scoreboard contained 4,996 views, 746 cart additions and 166 purchases, matching 5,908 distinct valid events.

**First response.** The on-call data engineer checks whether the streaming application is running, reviews processing errors and outstanding files, and restores processing using the existing checkpoint. The engineer confirms file completion, database reconciliation and scoreboard consistency before closing the incident.

Deleting the checkpoint or re-uploading files is not the first response.

**Triple demand.** The same threshold and notification policy apply at higher arrival rates. One active incident groups overdue files, reducing repeated notifications during a backlog. The monitoring overhead itself has not been independently load-tested at triple demand.

**Monitoring failures.** An unsuccessful checkpoint or database inspection cannot establish recovery. The monitor records the inspection error and preserves the active incident state.

**Monitor restart.** The monitor can restore an unresolved incident from its saved state when restarted within the same container. The demonstrated temporary state-file location does not preserve that information across container recreation.

**A queue replacing the folder.** The independent monitor, freshness threshold, incident ownership and notification policy remain applicable. Reliable message arrival timestamps and committed progress for each partition would replace the file-based completion comparison.