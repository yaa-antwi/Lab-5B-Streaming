# ADR-005: Monitor outstanding file deliveries independently of ingestion

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Data Engineer

## Context

Nana relies on the live scoreboard to assess shopper activity during promotions. A delayed file can cause the scoreboard to understate current views, cart additions and purchases even when the existing figures remain internally consistent.

The freshness requirement is 30 seconds from file arrival to queryable processing results.

The pipeline also receives late events, malformed records and repeated deliveries. Monitoring must distinguish these conditions from an actual processing delay.

The replay experiment produced 107 physical files but only 75 distinct stored source filenames. Monitoring stored business records alone would incorrectly identify the 32 successfully replayed files as outstanding.

## Decision

Run an independent Python monitor that compares physical arrivals with committed Spark file-source progress and PostgreSQL batch history every five seconds.

Send an alert when an outstanding file exceeds 30 seconds, repeat every five minutes while unresolved and send one recovery notification when no overdue files remain.

## Alternatives considered

### Alternative A: Monitor time since the last database commit

- **How it would work:** Compare the current time with the latest committed batch timestamp.
- **Why it is attractive:** A single database query is inexpensive and simple to maintain.
- **Why rejected:** A quiet feed could trigger unnecessary alerts. Recent successful batches could also conceal an older outstanding file.

### Alternative B: Monitor the newest shopper event timestamp

- **How it would work:** Compare the latest event timestamp in the reporting layer with the current time.
- **Why it is attractive:** The existing reporting data already contains event timestamps.
- **Why rejected:** Late shopper events can arrive long after they occurred. Event age and processing delay measure different conditions.

### Alternative C: Compare landing filenames with stored event filenames

- **How it would work:** Identify landing files absent from the raw event and quarantine tables.
- **Why it is attractive:** The required filenames are already stored in PostgreSQL.
- **Why rejected:** A successfully processed replay can produce no additional stored records. The replay experiment demonstrated 32 such physical deliveries.

### Alternative D: Send alerts from the ingestion application

- **How it would work:** Check processing delays at the end of every micro-batch and send a notification when the threshold is exceeded.
- **Why it is attractive:** The application already has access to processing progress and event metadata.
- **Why rejected:** A stopped or stalled application cannot reliably report its own failure.

### Alternative E: Maintain a separate file completion table

- **How it would work:** Record each physical delivery in PostgreSQL within the existing batch transaction.
- **Why it is attractive:** Completion records would be independent of Spark's checkpoint file format and could support longer-term operational reporting.
- **Why rejected:** The current checkpoint and batch history already establish file completion for the supplied immutable landing files. An additional table would require changes to the tested write path and reconciliation of existing deliveries.

## Consequences

- **What this buys:** Independent detection when ingestion stops, correct handling of quiet periods and repeated deliveries, and visible alert and recovery notifications through the operations inbox.
- **What this costs:** A separate monitoring process, periodic database connections, filesystem inspection and a small incident-state file. The monitor also depends on the checkpoint format used by the current streaming source.
- **What it costs the client if I am wrong:** Missed alerts could leave Nana making decisions from delayed activity figures. Excessive alerts could cause operations staff to ignore genuine incidents. Incorrect recovery notifications could conceal an unresolved backlog.
- **What would make me revisit this:** A change in checkpoint format, removal of historical landing files, excessive inspection time, increased file volumes, a requirement for durable incident history or migration to a queue.

The 30-second threshold follows Nana's freshness requirement. A five-second inspection interval provides approximately six opportunities to inspect progress during that window without continuously querying the database.

The first alert is sent on detection. A five-minute reminder interval limits repeated notifications while keeping unresolved incidents visible. A single recovery notification closes the incident when no outstanding file exceeds the threshold.

The first response is to check ingestion availability, inspect outstanding files and processing errors, and resume from the existing checkpoint. Operations must verify reconciliation before closing the incident.

## What this survives

**Idle periods.** The monitor remains healthy when there are no outstanding files, even if the ingestion application has been stopped for longer than 30 seconds.

**Repeated deliveries.** Successfully committed replay files are recognised through source progress. The monitor accounted for all 107 physical files, including 32 replays, without requiring duplicate business records.

**Ingestion interruption.** The independent monitor detected a deliberately delayed file at 32.8 seconds of age and sent an alert. Processing resumed from the existing checkpoint and the recovery notification was sent after 255.2 seconds. All 116 incoming records reconciled.

**Triple demand.** The ingestion workload at three times normal demand met the freshness target. Monitoring uses the same outstanding-file rule at higher volume. Its inspection cost should be reviewed as retained file history grows.

**Database or checkpoint failure.** An unsuccessful inspection produces a monitoring error and preserves the current incident state. It cannot establish that processing has recovered.

**Monitor restart.** An unresolved incident is restored from its saved state when the process restarts within the same container. Persistent storage would be required to retain this state across container recreation.

**Queue migration.** The independent monitoring process, freshness threshold, notification policy and recovery behaviour remain applicable. Queue arrival timestamps and committed partition progress would replace the file and checkpoint comparison.