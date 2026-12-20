# Kloud Kart Streaming Pipeline Runbook

## 1. Purpose

This runbook explains how to start, stop, monitor and recover the Kloud Kart
live shopper pipeline.

The pipeline must:

- Make incoming shopper activity queryable within 30 seconds of file arrival.
- Maintain accurate views, cart additions and purchase counts.
- Prevent duplicate counting when files are re-uploaded.
- Recover from interruptions without losing committed data.
- Handle late and out-of-order events.
- Notify Operations when reporting becomes stale.

## 2. Ownership

| Responsibility | Owner |
|---|---|
| First response to pipeline incidents | On-call data engineer |
| Pipeline recovery and reconciliation | Data engineering team |
| Business impact and escalation | Operations lead |
| Purchase reconciliation | Finance |
| Reporting validation | Data analyst |

The on-call data engineer investigates alerts first. Escalate to the
Operations lead when reporting remains unavailable or the accuracy of
published figures cannot be established.

## 3. Operating environment

Run all PowerShell commands from the Module 5B project directory.

| Component | Configuration |
|---|---|
| Processing engine | Spark Structured Streaming 4.1.3 |
| Analytics database | PostgreSQL 16 |
| Spark CPU allocation | 2 CPUs |
| Spark memory allocation | 4 GiB |
| Spark execution mode | local[2] |
| Source | CSV files |
| Processing trigger | 3 seconds |
| Maximum files per trigger | 10 |
| Late event threshold | 30 minutes |
| Freshness threshold | 30 seconds |
| Monitoring interval | 5 seconds |
| Alert reminder interval | 300 seconds |
| Alert destination | Mailpit |
| Reporting timezone | UTC |

Database credentials are supplied through the environment configuration.
Never print, hardcode or commit passwords.

## 4. Data protection rules

Before performing any recovery:

- Preserve the existing landing files.
- Preserve the existing checkpoint.
- Preserve committed database records.
- Do not truncate reporting tables.
- Do not manually change processed batch records.
- Do not start competing streaming writers against the same checkpoint.
- Do not re-upload files as the first recovery action.
- Do not delete Docker volumes.
- Do not disable database constraints to force processing.
- Do not expose database credentials in diagnostic output.

The Module 5A historical Iceberg warehouse is separate from the live
streaming environment.

Do not modify, rebuild or delete its nine curated tables during a
streaming incident.

Historical data from Module 5A must not be inserted into the current
live scoreboard as part of incident recovery.

## 5. Start the environment

### 5.1 Inspect the services

```powershell
docker compose ps -a
```

Confirm the PostgreSQL and Spark services are available.

### 5.2 Start the required services

If the services are stopped:

```powershell
docker compose up -d
```

Start the alert service:

```powershell
docker compose --profile alerts up -d --no-deps mailpit
```

Inspect service status again:

```powershell
docker compose ps
```

Do not recreate running containers unnecessarily.

### 5.3 Check database availability

```powershell
docker compose exec -T db pg_isready
```

PostgreSQL must report that it is accepting connections.

Database availability alone does not establish that the streaming writer
has the required permissions.

### 5.4 Inspect existing processing progress

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Record:

- Query identifier.
- Latest Spark commit.
- Latest database batch.
- Committed database batches.
- Committed source occurrences.
- Physical landing files.
- Completed files.
- Outstanding files.

Investigate unexpected differences before starting another writer.

### 5.5 Start the streaming application

Confirm that another instance of the streaming application is not
already running.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Confirm that the writer permission check passes.

For an existing deployment, the application must resume using its
existing checkpoint and query identifier.

Do not create a new checkpoint during an ordinary restart.

## 6. Start freshness monitoring

Open a separate PowerShell terminal in the Module 5B project directory.

```powershell
docker compose exec spark python3 -u `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-interval 5 `
    --repeat-interval 300 `
    --smtp-host mailpit `
    --smtp-port 1025 `
    --sender "monitoring@kloudkart.test" `
    --recipient "operations@kloudkart.test" `
    --state-file /tmp/kk5b_freshness_incident.json
```

Open the Mailpit interface:

http://localhost:8025

The monitor runs independently of the streaming application so that
stopping ingestion does not also stop freshness detection.

The incident state file survives a monitoring process restart while
the container remains available. It is not guaranteed to survive
container recreation.

Do not start multiple monitoring processes using the same incident
state file.

## 7. Check pipeline health

### 7.1 File completion

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Expected indicators after processing catches up:

```text
FILE_RECONCILIATION=PASS
BATCH_ALIGNMENT=PASS
DELIVERY_STATE=CURRENT
```

### 7.2 Freshness

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

Expected indicator:

```text
FRESHNESS_CHECK=PASS
```

### 7.3 Interpret the results

| Observation | Interpretation | Action |
|---|---|---|
| No outstanding files | All currently discovered files are accounted for | Continue monitoring |
| Outstanding files younger than 30 seconds | Processing is within the freshness target | Observe progress |
| Outstanding files older than 30 seconds | Freshness target breached | Investigate immediately |
| Spark and database batches align | Committed processing progress agrees | Continue monitoring |
| Database commit temporarily ahead of Spark | Database transaction may have completed before checkpoint commit | Inspect the active batch and retry state |
| Spark commit ahead of database | Possible missing database commit or inconsistent recovery state | Stop processing and investigate |
| No new files and no processing errors | Feed may be idle | Check expected feed activity |
| New files arriving without processing progress | Pipeline may be stuck | Investigate application and database |
| Database unavailable | Processing cannot be confirmed | Restore database availability |
| Reconciliation failure | Published figures cannot be trusted | Investigate before declaring recovery |

A running container does not prove that the streaming application is
healthy.

A successful freshness inspection does not independently prove that
the business figures are correct.

Temporary batch differences must be distinguished from persistent
inconsistencies. Perform final alignment checks after in-flight
processing has completed.

## 8. Stop the streaming application

For a planned shutdown:

1. Coordinate with the feed owner if the feed must be paused.
2. Allow outstanding files to finish processing where possible.
3. Inspect file completion and batch alignment.
4. Stop the application using Ctrl+C in its running terminal.
5. Confirm that the streaming application has stopped.
6. Inspect the committed processing state again.
7. Preserve the checkpoint and database records.

Do not stop PostgreSQL while the application is writing unless the
interruption is part of an authorised incident drill.

The freshness monitor should remain running when ingestion is stopped
but incoming files are still expected.

## 9. Respond to a freshness alert

### 9.1 Detection

The monitor checks outstanding files every five seconds.

An incident begins when an outstanding file exceeds the 30-second
freshness threshold.

The monitor sends an initial alert, maintains the existing incident
while overdue files remain, and sends a reminder after 300 seconds
if the incident continues.

A recovery notification is sent when no overdue files remain.

### 9.2 First response

The on-call data engineer must:

1. Record the incident identifier and detection time.
2. Inspect whether the streaming application is running.
3. Inspect outstanding files.
4. Check database availability.
5. Inspect recent application errors.
6. Check Spark and database batch alignment.
7. Identify whether processing has stopped, slowed or failed.

Run:

```powershell
docker compose ps
```

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

### 9.3 Restore processing

If the application has stopped and the checkpoint remains compatible,
restart it using the command in Section 5.5.

Do not delete the checkpoint.

If the application is running but making no progress, investigate
database connectivity, resource pressure, blocked transactions and
processing errors before restarting it.

### 9.4 Confirm recovery

Recovery requires:

- No overdue files.
- No unexpected outstanding files after catch-up.
- Spark and database batch alignment.
- Successful source reconciliation.
- No duplicate valid event identifiers.
- Accurate scoreboard counts.
- Recovery notification associated with the original incident.

An alert clearing is not sufficient evidence that the data is correct.

## 10. Incident Drill 1: Streaming job dies mid-batch

### 10.1 Scenario

The streaming application is interrupted while writing a micro-batch
to PostgreSQL.

The instructor determines the interruption point.

The recovery objective is to resume processing without losing source
records or counting valid events more than once.

### 10.2 What can happen during the interruption

| Interruption point | Expected recovery behaviour |
|---|---|
| Before the database transaction commits | Uncommitted changes are rolled back |
| During the database transaction | PostgreSQL rolls back the incomplete transaction when the connection terminates |
| After database commit but before Spark checkpoint commit | Spark may retry the batch; the committed batch record prevents repeated application |
| After database and checkpoint commits | Processing resumes from the next uncommitted batch |

The database transaction protects raw event changes, quarantine records,
conflict handling, scoreboard updates and batch reconciliation from
being partially committed.

A database commit and a Spark checkpoint commit are separate operations.
The retry safeguards must handle the gap between them.

### 10.3 Recovery procedure

1. Record the interruption time.
2. Identify the interrupted application.
3. Confirm that the failed application is no longer writing.
4. Preserve the landing files and checkpoint.
5. Record the latest Spark commit.
6. Record the latest committed database batch.
7. Inspect the database for incomplete or blocked transactions.
8. Identify the batch that may have been in flight.
9. Restore database availability if required.
10. Restart the application using its existing checkpoint.
11. Allow processing to catch up.
12. Reconcile the source, raw events and scoreboard independently.
13. Confirm that freshness has recovered.

Use the file completion inspection before and after restarting:

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Restart using Section 5.5.

### 10.4 Determine what was in flight

Compare the checkpoint progress, application output and committed
database batch records.

Establish whether:

- The interrupted batch had started.
- The database transaction committed.
- Spark recorded the batch as committed.
- The batch was retried after restart.
- The retry inserted new records or recognised an existing commit.

Do not infer the interruption point solely from the final row counts.

### 10.5 Acceptance criteria

| Check | Required result |
|---|---|
| Source occurrences accounted for | All |
| Missing expected raw event versions | 0 |
| Unexpected raw event versions | 0 |
| Duplicate valid event identifiers | 0 |
| Missing scoreboard groups | 0 |
| Additional scoreboard groups | 0 |
| Incorrect scoreboard counts | 0 |
| Outstanding files after catch-up | 0 |
| Spark and database batch alignment | Pass |
| Original checkpoint preserved | Yes |
| Original query generation preserved | Yes |

The independent comparison must use the actual feed and the established
event eligibility rules.

Matching overall totals alone is insufficient because missing records
and duplicate records could cancel each other out.

## 11. Incident Drill 2: Checkpoint-breaking aggregation change

### 11.1 Scenario

Operations requests a change to the scoreboard aggregation that makes
the existing streaming query state incompatible with the current
checkpoint.

The instructor supplies the exact aggregation change.

The recovery objective is to publish the revised scoreboard with
correct activity for the current business day and continue processing
incoming events without omissions or double-counting.

### 11.2 Establish the change

Before modifying the application, establish:

- The existing aggregation definition.
- The requested aggregation definition.
- The new grouping dimensions.
- The counting unit.
- The business-day boundary.
- The effect on late events.
- The effect on duplicate and conflicting events.
- Whether the change genuinely affects Spark checkpoint compatibility.

A change to a PostgreSQL reporting query does not automatically make
a Spark checkpoint incompatible.

Do not manufacture a checkpoint failure by deleting a working checkpoint.

### 11.3 Preserve the original deployment

Preserve:

- Existing application code.
- Existing checkpoint.
- Existing query identifier.
- Existing reporting tables.
- Existing raw event history.
- Existing committed batch records.
- Existing landing files.

Record the current reporting and processing state before migration.

### 11.4 Establish a separate processing generation

Prepare the revised application using:

- A separate checkpoint location.
- A separate query generation.
- Separate revised reporting storage.
- The same established event validation rules.
- The same duplicate and conflict handling guarantees.

Do not allow the revised and original applications to compete for
the same checkpoint or overwrite each other's reporting state.

The exact deployment commands depend on the instructor's requested
aggregation and must be established before executing the migration.

### 11.5 Establish the rebuild boundary

Record a consistent boundary between the retained event history
and incoming activity.

The boundary must identify which source occurrences and committed
events are already included in the rebuild.

Do not rely on event timestamps alone because late and out-of-order
events can arrive after the boundary is established.

### 11.6 Rebuild the current business day

Use the retained eligible live events to calculate the revised
scoreboard for the current business day.

The retained raw event history provides the underlying records
needed to reconstruct event eligibility and revised groupings.

Do not rebuild from the old aggregated scoreboard if it does not
contain the dimensions required by the new aggregation.

Do not import the two-year Module 5A history into the current day's
live scoreboard.

### 11.7 Catch up with incoming activity

Process activity arriving during the rebuild.

Confirm that:

- Events already included in the rebuild are not counted again.
- Newly arriving events are included.
- Late events update the correct reporting period.
- Conflicting events remain subject to the established eligibility rules.
- No source occurrences fall between the rebuild and live processing.

### 11.8 Validate the revised scoreboard

Independently calculate the expected scoreboard from eligible live
events using the revised business definition.

Compare expected and actual results in both directions.

| Check | Required result |
|---|---|
| Missing expected groups | 0 |
| Additional unexpected groups | 0 |
| Duplicate groups | 0 |
| Incorrect group counts | 0 |
| Unaccounted eligible events | 0 |
| Unprocessed source files after catch-up | 0 |

If the revised aggregation changes the counting unit, reconcile
against the new business definition rather than requiring the old
and new totals to match automatically.

### 11.9 Switch reporting

Once validation passes:

1. Confirm the revised reporting state is complete.
2. Establish a final consistent processing boundary.
3. Confirm all required activity is included through that boundary.
4. Switch the analyst's reporting interface in a controlled transaction
   where the revised schema permits it.
5. Confirm that reporting queries return the revised results.
6. Confirm that subsequent incoming events update the revised scoreboard.
7. Repeat the independent reconciliation.

Do not expose a partially rebuilt scoreboard.

### 11.10 Rollback

If validation or switch-over fails:

1. Stop publishing the revised reporting version.
2. Preserve the revised checkpoint and diagnostic information.
3. Restore the original reporting interface if it was changed.
4. Restore the original application where necessary.
5. Reconcile activity arriving during the attempted migration.
6. Confirm that the original reporting version is current and accurate.
7. Investigate the failure before attempting another migration.

Restoring an old reporting interface without reconciling intervening
activity is not a complete rollback.

## 12. Checkpoint management

| Situation | Delete checkpoint? | Reason |
|---|---|---|
| Ordinary application restart | No | Required to resume processing |
| Mid-batch interruption | No | Required to recover uncommitted processing |
| Temporary database failure | No | Existing source progress remains valuable |
| Freshness breach | No | Deletion does not resolve the underlying cause |
| Duplicate file re-upload | No | Existing progress and duplicate safeguards must remain intact |
| Compatible application change | No | Existing state can be reused |
| Incompatible aggregation change | No | Preserve the original and create a separate checkpoint |
| Failed migration | No | Preserve recovery and investigation options |
| Retired processing generation | Conditional | Only after validation, retention and rollback requirements are satisfied |
| Disposable isolated test | Conditional | Only when the checkpoint is confirmed to belong exclusively to the test |

Checkpoint deletion is not a normal recovery procedure.

Before deleting a retired checkpoint, confirm that:

- No application is using it.
- Its processing generation has been formally retired.
- The replacement deployment has been validated.
- Required source data remains available.
- Rollback is no longer required.
- The retention decision has been authorised.

## 13. Database reconciliation

Run the following read-only inspection from the Module 5B project
directory.

```powershell
@'
import psycopg

with psycopg.connect(connect_timeout=5) as conn:
    with conn.cursor() as cur:

        cur.execute(
            "SET TRANSACTION ISOLATION LEVEL "
            "REPEATABLE READ READ ONLY"
        )

        cur.execute("""
            SELECT
                query_id,
                count(*),
                coalesce(sum(source_rows), 0),
                coalesce(sum(
                    new_events
                    + duplicate_rows
                    + conflicting_rows
                    + quarantined_rows
                ), 0)
            FROM streaming.processed_batches
            GROUP BY query_id
            ORDER BY query_id
        """)

        batches = cur.fetchall()
        source_ok = True

        print("BATCH RECONCILIATION")

        for query_id, count, source, accounted in batches:
            print("Query:", query_id)
            print("Committed batches:", count)
            print("Source occurrences:", source)
            print("Accounted occurrences:", accounted)
            print("Difference:", source - accounted)

            if source != accounted:
                source_ok = False

        cur.execute("""
            SELECT
                count(*),
                count(DISTINCT event_id)
            FROM streaming.valid_events
        """)

        valid, unique = cur.fetchone()

        cur.execute("""
            SELECT
                coalesce(sum(views), 0),
                coalesce(sum(cart_adds), 0),
                coalesce(sum(purchases), 0)
            FROM streaming.live_scoreboard
        """)

        views, carts, purchases = cur.fetchone()
        activity = views + carts + purchases

        print("\nVALID EVENTS")
        print("Valid events:", valid)
        print("Unique identifiers:", unique)

        print("\nSCOREBOARD")
        print("Views:", views)
        print("Cart additions:", carts)
        print("Purchases:", purchases)
        print("Total activity:", activity)

        uniqueness_ok = valid == unique
        scoreboard_ok = valid == activity

        print(
            "SOURCE_RECONCILIATION:",
            "PASS" if source_ok else "FAIL"
        )

        print(
            "VALID_EVENT_UNIQUENESS:",
            "PASS" if uniqueness_ok else "FAIL"
        )

        print(
            "SCOREBOARD_TOTAL:",
            "PASS" if scoreboard_ok else "FAIL"
        )

        if not all([
            source_ok,
            uniqueness_ok,
            scoreboard_ok
        ]):
            raise SystemExit(1)
'@ | docker compose exec -T spark python3 -
```

This inspection applies to the original scoreboard definition, where
each eligible event contributes once to one of the three activity
measures.

If the aggregation definition changes, revise the scoreboard
reconciliation accordingly.

This inspection checks internal consistency. It does not replace
the independent feed-to-database and group-level comparisons
required to close either incident drill.

## 14. Protected reference state

The following state was established after the Stage 6 freshness
recovery on 20 December 2026.

| Metric | Verified value |
|---|---:|
| Physical landing files | 108 |
| Completed files | 108 |
| Outstanding files | 0 |
| Committed source occurrences | 8,503 |
| Accounted source occurrences | 8,503 |
| Unaccounted source occurrences | 0 |
| Valid events | 5,908 |
| Unique valid event identifiers | 5,908 |
| Views | 4,996 |
| Cart additions | 746 |
| Purchases | 166 |
| Total scoreboard activity | 5,908 |
| Committed database batches | 24 |
| Latest Spark commit | 23 |
| Latest database batch | 23 |
| Query generations | 1 |

These figures are a reference point, not permanent operating targets.

Additional legitimate activity will increase the relevant counts.

Any changes must be explained by newly processed source occurrences
and the established event eligibility rules.

## 15. Isolated incident rehearsals

Use an isolated environment for rehearsals where the instructor
permits it.

The rehearsal must use:

- A separate temporary database.
- A separate landing directory.
- A separate checkpoint.
- A separate monitoring state file.
- Database permissions restricted to the rehearsal environment.
- The existing Spark image and application implementation.
- The supplied event generator.

Before starting a rehearsal, verify that its resolved database and
filesystem locations do not point to the existing live environment.

After the rehearsal, confirm that the protected live state and
Module 5A historical snapshots have not been modified by the rehearsal.

The actual instructor-directed drills must follow the environment
and timing specified by the instructor.

## 16. Finance reconciliation

Reconcile eligible purchase events against the scoreboard.

For independent Finance reconciliation, establish:

- The same business date.
- The same timezone.
- The same closing point.
- The same counting unit.
- The treatment of cancellations and returns.
- The treatment of late-arriving activity.
- A reliable relationship between purchase events and Finance records.

The Module 5A historical order tables must not be treated as
independent Finance records for unrelated live simulator activity.

Without a comparable independent Finance total, report daily Finance
agreement as unverified.

Do not claim that scoreboard reconciliation alone proves agreement
with Finance.

## 17. Incident closure

An incident may be closed when:

- The application is processing normally.
- Freshness is within the required threshold.
- Outstanding files have been processed.
- Source occurrences reconcile.
- Raw event versions reconcile against the feed.
- Duplicate valid identifiers are absent.
- Scoreboard groups and counts reconcile independently.
- The reporting interface returns current results.
- The original incident has received a recovery notification
  where applicable.
- Any remaining limitations have been communicated.

Record the incident timeline, business impact, recovery actions
and follow-up responsibilities.

## 18. Runbook validation status

| Procedure | Status |
|---|---|
| Application startup | Demonstrated |
| Ordinary application restart | Demonstrated |
| File completion inspection | Demonstrated |
| Database batch reconciliation | Demonstrated |
| Valid event uniqueness inspection | Demonstrated |
| Scoreboard total reconciliation | Demonstrated |
| Freshness alert firing | Demonstrated |
| Freshness alert clearing | Demonstrated |
| Five-minute reminder delivery | Not exercised |
| Instructor-directed mid-batch interruption | Pending drill |
| Checkpoint-breaking aggregation migration | Pending instructor change |
| Revised scoreboard switch-over | Pending drill |
| Migration rollback | Pending rehearsal |
| Independent teammate runbook execution | Pending |

The completed procedures provide the foundation for incident recovery.

They do not substitute for executing and reconciling the two
instructor-directed incident drills.

## Database concurrency and deadlock prevention

The streaming application processes one database batch at a time.

The database uses a transaction-level advisory lock to prevent competing batch writers from entering the permanent-write section simultaneously.

The batch operation also uses a single transaction for event changes, conflict handling, quarantine, batch reconciliation and scoreboard updates.

### Safeguards

| Safeguard | Purpose |
|---|---|
| Transaction-level advisory lock | Serialises competing batch writers |
| Non-blocking lock acquisition in the revised implementation | Rejects a competing writer instead of making it wait indefinitely |
| Lock timeout | Limits database lock waiting |
| Statement timeout | Limits prolonged SQL execution |
| Atomic transaction | Commits all batch changes together or rolls them back |
| Batch fingerprint | Detects reuse of a batch identifier with different input |
| Primary-key constraints | Protects event and batch identities |
| Source-position validation | Prevents duplicate or inconsistent source positions |

### If another writer is active

1. Do not start another streaming application against the same checkpoint.
2. Check whether the existing application is still processing.
3. Inspect database activity and recent application errors.
4. Allow the active transaction to finish where possible.
5. If the writer is no longer active, establish whether its transaction committed or rolled back.
6. Restart using the existing checkpoint after confirming the database state.

A competing writer rejected by the advisory lock must not be treated as a successful batch.

### If a lock timeout or deadlock occurs

1. Record the database error and affected batch.
2. Do not manually mark the batch as committed.
3. Allow the failed transaction to roll back.
4. Inspect whether the batch has an existing committed record.
5. Retry through the normal application path only after confirming the original transaction outcome.
6. Reconcile source occurrences, valid events and scoreboard totals.

The advisory lock reduces competing-writer deadlock risk. It does not guarantee that every possible database transaction is deadlock-free.

Do not disable the lock, constraints or transaction safeguards to force processing.