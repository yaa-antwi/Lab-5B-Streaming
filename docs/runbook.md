# Kloud Kart streaming operations runbook

## 1. Purpose

This runbook explains how to start, monitor, stop and recover Kloud Kart's live shopper activity pipeline.

The service must make incoming shopper activity queryable within 30 seconds while preventing repeated deliveries from inflating raw event records or scoreboard counts.

The on-call data engineer is responsible for restoring processing, reconciling recovered activity and informing Operations when reporting is reliable again.

## 2. Operating environment

| Component | Configuration |
|---|---|
| Streaming engine | Spark 4.1.3 |
| Analytics database | PostgreSQL 16 |
| Spark CPU allocation | 2 CPUs |
| Spark container memory | 4 GiB |
| Spark driver memory | 2 GiB |
| Processing trigger | 3 seconds |
| Maximum files per trigger | 10 |
| Freshness target | 30 seconds |
| Late-event classification | 30 minutes |
| Reporting timezone | UTC |
| Monitoring interval | 5 seconds |
| Reminder interval | 300 seconds |

Run PowerShell commands from the project root.

Use the local `.env` file for connection settings. Never place passwords in commands, reports or committed configuration.

### Responsibilities

| Role | Responsibility |
|---|---|
| Database administrator | Installation, permissions and database recovery |
| Streaming writer | Apply validated batches and update operational reporting |
| Analyst | Read approved reporting views and investigate scoreboard figures |
| On-call data engineer | Monitor processing, investigate incidents and reconcile recovery |

## 3. Data protection rules

- Preserve incoming files, database contents and checkpoints during recovery.
- Confirm the intended database and container before executing incident commands.
- Run only one ingestion writer against the operational processing generation.
- Never edit Spark checkpoint files manually.
- Never truncate operational tables to resolve a failed batch.
- Do not remove database volumes during ordinary recovery.
- Keep the original reporting generation available until the replacement reconciles.
- Use separate databases and directories for incident rehearsals.
- Leave the Module 5A historical Iceberg tables unchanged.

The operational database is `kloudkart`. Isolated rehearsal databases use the naming convention `kk5b_load_<run_id>`.

## 4. Start the environment

Validate the configuration.

```powershell
docker compose config --quiet
```

Start the required services.

```powershell
docker compose up -d --wait db spark
docker compose ps
```

Start the notification service.

```powershell
docker compose --profile alerts up -d --no-deps mailpit
```

Confirm that the streaming service uses the restricted database writer.

```powershell
docker compose exec -T spark python3 -c "import psycopg; c=psycopg.connect(connect_timeout=5); print(c.execute('SELECT current_user, current_database()').fetchone()); c.close()"
```

The expected operational connection is `kk5b_writer` on `kloudkart`.

If authentication fails, inspect the configured environment and assigned database login. Do not substitute the administrator account to bypass a writer authentication failure.

## 5. Start continuous ingestion

Check whether the application is already running.

```powershell
docker compose top spark
```

If Job 04 is already running, investigate its progress before starting another instance.

Start the streaming application.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Confirm that the writer validation succeeds and the application reports `STREAM_STARTED`.

Record the query identifier when investigating an incident.

An ordinary restart using the same checkpoint should preserve the query identifier. The individual run identifier can change.

## 6. Start freshness monitoring

Start the independent monitor in a separate terminal after committed streaming progress has been established.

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

Open the operations inbox at `http://localhost:8025` when using the default published port.

The monitor checks outstanding files independently of the ingestion application.

It sends an initial alert when a delivery exceeds 30 seconds, maintains the incident while overdue files remain and sends a recovery notification when the overdue population clears.

An unresolved incident is configured to generate a reminder every five minutes.

The temporary state file can preserve incident information across monitor process restarts within the same container. Recreating the container can remove that state.

## 7. Check pipeline health

Inspect delivery completion.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Inspect freshness.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

| Observation | Interpretation | Action |
|---|---|---|
| All files complete and committed progress aligned | Processing is current | Continue monitoring |
| No incoming files and no outstanding deliveries | Feed is idle | No recovery required |
| Outstanding files within 30 seconds | Processing is underway | Observe the next inspection |
| Outstanding file older than 30 seconds | Freshness breach | Begin incident response |
| Outstanding files increase across checks | Processing may be falling behind | Inspect application and database progress |
| Database progress ahead of Spark completion | A previous database commit may be awaiting checkpoint completion | Inspect the corresponding batch |
| Spark progress ahead of database progress | Possible inconsistent recovery state | Stop and investigate |
| Database or checkpoint inspection fails | Processing health cannot be established | Investigate the inspection failure |

A quiet feed can legitimately have no recent database commits.

## 8. Planned shutdown

1. Stop the source generator.
2. Allow outstanding files to complete.
3. Confirm that Spark and PostgreSQL progress agree.
4. Stop the streaming application using `Ctrl+C` once.
5. Allow the application time to terminate.
6. Stop the monitoring process in its own terminal.

Confirm that the ingestion process has stopped.

```powershell
docker compose top spark
```

If an interruption produces a Py4J communication error, inspect the committed database and checkpoint state before restarting. Do not assume that an error during shutdown means that the last database transaction failed.

Stop the services while preserving their data.

```powershell
docker compose --profile alerts stop
```

Resume using the original startup commands and checkpoint.

## 9. Respond to a freshness alert

The first responder is the on-call data engineer.

1. Record the incident identifier, detection timestamp, oldest outstanding file and number of overdue files.
2. Confirm whether Job 04 is running.
3. Inspect recent processing errors and database availability.
4. Check the latest committed database batch and Spark checkpoint.
5. Preserve the existing source files and checkpoint.
6. Restore ingestion if the application has stopped.
7. Observe whether the backlog decreases.
8. Reconcile accepted events and scoreboard totals.
9. Confirm receipt of the recovery notification.
10. Inform Operations which reporting period was affected.

If the backlog continues increasing, investigate processing capacity, transaction failures and competing writers.

Do not reset the checkpoint or re-upload files as an initial response.

## 10. Incident Drill 1: Application interruption

### 10.1 Capture the incident

Record the following information before restarting where possible.

- UTC interruption and detection timestamps.
- Streaming query identifier and current run identifier.
- Latest Spark offset and completion record.
- Latest committed database batch.
- Delivered and outstanding source files.
- Application error messages.
- Active database operation and transaction state.
- Relevant container termination information.

Inspect the application and database logs.

```powershell
docker compose top spark

docker compose logs `
    --timestamps `
    --tail 100 `
    db
```

Retain the terminal output from the streaming application. Commands launched through a separate container execution process may not appear in the main container logs.

Where administrative access is available, inspect database activity.

```powershell
@'
BEGIN TRANSACTION READ ONLY;

SELECT
    datname,
    application_name,
    state,
    xact_start,
    query_start,
    wait_event_type,
    wait_event
FROM pg_stat_activity
WHERE datname = current_database()
  AND pid <> pg_backend_pid()
ORDER BY query_start;

COMMIT;
'@ | docker compose exec -T db sh -c `
    'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

### 10.2 Determine what was in flight

Compare the latest recorded offset, Spark completion and database batch for the same streaming query.

| State | Interpretation |
|---|---|
| Offset recorded without database commit or Spark completion | The planned batch requires processing or retry |
| Database commit exists without Spark completion | The batch may be retried after a successful database commit |
| Database commit and Spark completion both exist | The batch completed |
| Spark completion exists without a corresponding database commit | Investigate inconsistent recovery state before proceeding |

A recorded offset establishes planned progress. Additional evidence is required to identify the exact database statement executing at interruption.

### 10.3 Restore processing

1. Confirm that the previous writer has stopped.
2. Preserve the existing database, landing files and checkpoint.
3. Confirm database availability.
4. Restart Job 04 using the command in Section 5.
5. Verify that the original query identity is retained.
6. Allow outstanding files to complete.
7. Run the reconciliation checks in Section 12.

An incomplete database transaction is rolled back when its connection terminates.

Where the database committed before Spark recorded completion, the existing batch identity and fingerprint checks prevent the same committed batch from being applied twice.

### 10.4 Recovery acceptance criteria

- Every delivered occurrence is accounted for.
- Previously committed activity remains available.
- Accepted event identifiers are unique.
- Repeated delivery does not inflate activity.
- Rejected records remain traceable.
- The scoreboard matches accepted events by category and minute.
- Committed Spark and database progress agree.
- No overdue files remain.

### 10.5 Verified recovery rehearsal

The isolated rehearsal contained seven files and 554 source occurrences.

| Measurement | Result |
|---|---:|
| First committed batch | 106 |
| Remaining source occurrences | 448 |
| Duplicate occurrences | 2 |
| Accepted unique events | 552 |
| Views | 472 |
| Cart additions | 66 |
| Purchases | 14 |
| Scoreboard differences | 0 |
| Unaccounted occurrences | 0 |

The original query identity was preserved. Both committed batches appeared in the database and the Spark checkpoint.

## 11. Incident Drill 2: Checkpoint-breaking aggregation change

### 11.1 Establish the change

Confirm the requested grouping keys, activity measures, business-day definition and acceptance criteria.

The completed rehearsal changed the aggregation from minute and category to minute, category and device.

Job 04 maintains the operational scoreboard through PostgreSQL. The migration rehearsal uses separate stateful Spark aggregations to demonstrate the checkpoint implications of changing grouping keys.

The instructor's specified aggregation change takes precedence during an assessed incident.

### 11.2 Preserve the original deployment

Record the original reporting version, query identity, checkpoint location and accepted-event counts.

Keep the original application, checkpoint and reporting version available until the replacement has been reconciled.

Do not start an incompatible stateful aggregation against the existing checkpoint.

### 11.3 Prepare an isolated environment

Stop normal ingestion before preparing an isolated rehearsal so that the protected database and filesystem baselines remain stable.

Run the preparation utility once for a new rehearsal.

```powershell
python .\tests\run_incident_drill.py --prepare
```

Record the generated manifest location.

The preparation utility creates a separate database, container, landing directory, staging directory and checkpoint directory.

For an existing rehearsal, restore the saved resource identities.

```powershell
$manifestPath = Read-Host 'Incident manifest path'

$drill = Get-Content `
    -LiteralPath $manifestPath `
    -Raw -ErrorAction Stop |
    ConvertFrom-Json

$container = $drill.container
$database = $drill.database

if (
    $drill.status -ne 'READY' -or
    $drill.run_id -notmatch '^[0-9a-f]{32}$' -or
    $database -ne "kk5b_load_$($drill.run_id)" -or
    $container -ne "kk5b-drill-$($drill.run_id)"
) {
    throw 'Invalid rehearsal identity'
}

$actualDatabase = docker exec `
    "$container" printenv PGDATABASE

if (
    $LASTEXITCODE -ne 0 -or
    $actualDatabase -ne $database
) {
    throw 'Unexpected container database'
}
```

Repeat the identity restoration in each new PowerShell terminal.

Confirm that the mounted landing and checkpoint directories belong to the isolated environment.

```powershell
$details = docker inspect "$container" |
    ConvertFrom-Json |
    Select-Object -First 1

$details.Mounts |
    Where-Object {
        $_.Destination -in @(
            '/opt/kloudkart/landing',
            '/opt/kloudkart/checkpoints'
        )
    } |
    Select-Object Source, Destination, RW
```

Do not proceed if either mount points to the operational directories.

### 11.4 Establish the historical baseline

Copy the intended source files into the isolated landing directory and verify their contents against the intended source population.

Do not copy the original ingestion checkpoint.

Start the isolated ingestion application.

```powershell
docker exec -it "$container" `
    spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Wait until all source files complete.

```powershell
docker exec "$container" `
    python3 /opt/kloudkart/common/file_completion.py
```

Confirm that source occurrences and scoreboard totals reconcile. Stop the isolated ingestion application at the agreed reconstruction boundary.

Determine business dates from accepted event timestamps and preserve delayed activity belonging to previous business days.

### 11.5 Install the migration structures

Install the isolated reporting schema once.

```powershell
Get-Content `
    .\sql\05_drill_scoreboard_migration.sql `
    -Raw |
    docker compose exec -T db `
        psql -X `
        -v ON_ERROR_STOP=1 `
        -v "expected_database=$database" `
        -U kloudkart `
        -d "$database"

if ($LASTEXITCODE -ne 0) {
    throw 'Migration schema installation failed'
}
```

Copy the migration utilities.

```powershell
docker cp `
    .\tests\run_scoreboard_migration.py `
    "${container}:/tmp/run_scoreboard_migration.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Migration script copy failed'
}

docker cp `
    .\tests\catch_up_scoreboard.py `
    "${container}:/tmp/catch_up_scoreboard.py"

if ($LASTEXITCODE -ne 0) {
    throw 'Catch-up script copy failed'
}
```

The migration schema contains separate original and revised scoreboard tables. A reporting view exposes the selected version.

### 11.6 Reconstruct the historical activity

Create the original aggregation and preserve its checkpoint.

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    --conf "spark.sql.shuffle.partitions=4" `
    /tmp/run_scoreboard_migration.py `
    --database "$database" `
    --mode baseline
```

The baseline exports a consistent snapshot of accepted activity.

Create the revised aggregation using a separate checkpoint.

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    --conf "spark.sql.shuffle.partitions=4" `
    /tmp/run_scoreboard_migration.py `
    --database "$database" `
    --mode rebuild
```

The replacement rebuilds historical activity using the revised grouping keys.

Do not repeat the baseline or rebuild modes over existing aggregation checkpoints.

### 11.7 Validate both reporting versions

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    /tmp/run_scoreboard_migration.py `
    --database "$database" `
    --mode validate
```

Confirm that:

- The two aggregation checkpoints have different query identities.
- Each reporting version matches independently calculated accepted activity.
- Combining the revised device groups reproduces the original category-minute totals.
- Current-day history is complete.
- Earlier business-day activity remains available.
- No previously accepted activity has disappeared or been counted twice.

### 11.8 Catch up subsequent arrivals

Keep the original reporting version available while preparing the replacement.

Resume isolated ingestion using the original ingestion checkpoint. Allow subsequent files to arrive and confirm that each committed batch reconciles.

Pause the source producer and allow outstanding deliveries to complete before establishing the final reporting boundary.

Stop the isolated ingestion application and confirm that no outstanding files remain.

Run the catch-up utility.

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    --conf "spark.sql.shuffle.partitions=4" `
    /tmp/catch_up_scoreboard.py `
    --database "$database"

if ($LASTEXITCODE -ne 0) {
    throw 'Scoreboard catch-up failed'
}
```

The helper compares the original accepted history with the current accepted population and exports additional accepted events.

Both aggregation versions resume using their existing checkpoints.

If an earlier accepted event has been withdrawn or changed in a way that affects the aggregation, stop the migration and construct a new reporting generation from the corrected population.

The helper supports one controlled append-only catch-up delivery. Do not remove an existing additional snapshot to force another execution.

### 11.9 Switch reporting

Confirm that both reporting versions reconcile at the agreed migration boundary.

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    /tmp/run_scoreboard_migration.py `
    --database "$database" `
    --mode switch

if ($LASTEXITCODE -ne 0) {
    throw 'Reporting switch-over failed'
}
```

The reporting version selection changes within a database transaction.

Inspect the published interface.

```powershell
@'
BEGIN TRANSACTION READ ONLY;

SELECT
    version_number,
    switched_at
FROM migration_drill.reporting_version;

SELECT
    count(*) AS reporting_groups,
    count(DISTINCT device) AS device_groups,
    sum(views) AS views,
    sum(cart_adds) AS cart_additions,
    sum(purchases) AS purchases,
    sum(views + cart_adds + purchases) AS activity
FROM migration_drill.published_scoreboard;

COMMIT;
'@ | docker compose exec -T db `
    psql -X -v ON_ERROR_STOP=1 `
    -U kloudkart `
    -d "$database"
```

Confirm that the intended reporting version is available and that the published counts agree with the accepted population.

### 11.10 Rollback procedure

If the revised reporting version is unsuitable:

1. Pause further publishing changes.
2. Preserve both aggregation checkpoints.
3. Confirm the original version includes all accepted activity through the migration boundary.
4. Restore the original reporting version.

```powershell
docker exec "$container" `
    spark-submit `
    --master "local[2]" `
    /tmp/run_scoreboard_migration.py `
    --database "$database" `
    --mode rollback

if ($LASTEXITCODE -ne 0) {
    throw 'Reporting rollback failed'
}
```

5. Inspect the published reporting version.
6. Reconcile its activity against accepted events.
7. Investigate the replacement in isolation before attempting another switch.

The rollback command validates both versions. If validation prevents rollback, preserve the current reporting state and escalate for controlled repair.

### 11.11 Verified migration rehearsal

The original historical reconstruction contained 552 distinct accepted events across two business days.

The original aggregation produced 28 category-minute groups. The revised aggregation produced 51 category-minute-device groups.

| Activity | Original V1 | Revised V2 |
|---|---:|---:|
| Views | 472 | 472 |
| Cart additions | 66 | 66 |
| Purchases | 14 | 14 |
| Total | 552 | 552 |
| Reconciliation differences | 0 | 0 |

The revised reporting version was published, rolled back to the original version and published again without changing the historical activity totals.

A further controlled delivery contained one new Appliances purchase and an identical repeated occurrence.

The ingestion application accepted the purchase once and classified the additional copy as a duplicate.

| Measurement | Before catch-up | After catch-up |
|---|---:|---:|
| Source files | 7 | 8 |
| Source occurrences | 554 | 556 |
| Accepted events | 552 | 553 |
| Duplicate occurrences | 2 | 3 |
| Views | 472 | 472 |
| Cart additions | 66 | 66 |
| Purchases | 14 | 15 |
| Historical events changed | 0 | 0 |
| Outstanding files | 0 | 0 |

Both aggregation generations resumed from their existing checkpoints and committed the additional accepted event.

The original reporting version retained 28 groups. The revised version retained 51 groups. Both contained 553 activities and returned zero independent reconciliation differences.

The revised version was published successfully after catch-up.

The rehearsal preserved one accepted event belonging to 19 December 2026 and increased the accepted activity for 20 December 2026 from 551 to 552 events.

The exercise demonstrated historical reconstruction, controlled catch-up, duplicate protection, switch-over and rollback. Its reporting structures remain separate from the operational scoreboard.

A permanent live deployment of the revised aggregation would require ongoing synchronisation after the migration boundary.

## 12. Database reconciliation

Run the following inspection using the operational writer connection.

```powershell
@'
import psycopg

with psycopg.connect(connect_timeout=5) as connection:
    with connection.cursor() as cursor:

        cursor.execute("""
            SET TRANSACTION ISOLATION LEVEL
            REPEATABLE READ READ ONLY
        """)

        cursor.execute("""
            SELECT current_database(), current_user
        """)

        print("Database and user:", cursor.fetchone())

        cursor.execute("""
            SELECT
                count(*),
                coalesce(sum(source_rows), 0),
                coalesce(sum(
                    new_events
                    + duplicate_rows
                    + conflicting_rows
                    + quarantined_rows
                ), 0),
                count(*) FILTER (
                    WHERE source_rows <>
                        new_events
                        + duplicate_rows
                        + conflicting_rows
                        + quarantined_rows
                )
            FROM streaming.processed_batches
        """)

        batches, source, accounted, failed = (
            cursor.fetchone()
        )

        print("Committed batches:", batches)
        print("Source occurrences:", source)
        print("Accounted occurrences:", accounted)

        if batches == 0 or source != accounted or failed:
            raise RuntimeError(
                "Batch reconciliation failed"
            )

        cursor.execute("""
            SELECT
                count(*),
                count(DISTINCT event_id)
            FROM streaming.valid_events
        """)

        accepted, unique = cursor.fetchone()

        print("Accepted events:", accepted)
        print("Unique identifiers:", unique)

        if accepted != unique:
            raise RuntimeError(
                "Duplicate accepted identifiers"
            )

        cursor.execute("""
            WITH expected AS (
                SELECT
                    minute_start,
                    category,
                    count(*) FILTER (
                        WHERE event_type = 'view'
                    ) AS views,
                    count(*) FILTER (
                        WHERE event_type = 'add_to_cart'
                    ) AS cart_adds,
                    count(*) FILTER (
                        WHERE event_type = 'purchase'
                    ) AS purchases
                FROM streaming.valid_events
                GROUP BY minute_start, category
            ),
            actual AS (
                SELECT
                    minute_start,
                    category,
                    views,
                    cart_adds,
                    purchases
                FROM streaming.live_scoreboard
            ),
            differences AS (
                (
                    SELECT * FROM expected
                    EXCEPT ALL
                    SELECT * FROM actual
                )
                UNION ALL
                (
                    SELECT * FROM actual
                    EXCEPT ALL
                    SELECT * FROM expected
                )
            )
            SELECT count(*) FROM differences
        """)

        differences = cursor.fetchone()[0]

        print("Scoreboard differences:", differences)

        if differences:
            raise RuntimeError(
                "Scoreboard reconciliation failed"
            )

        print("DATABASE_RECONCILIATION=PASS")
'@ | docker compose exec -T spark python3 -
```

For an isolated incident, replace the final execution command with:

```powershell
docker exec -i "$container" python3 -
```

Compare the database population with the independently established number of delivered source occurrences.

For replay incidents, compare stored raw event contents, quarantine contents, accepted identifiers and scoreboard results before and after delivery.

## 13. Checkpoint management

| Situation | Delete checkpoint? | Required action |
|---|---|---|
| Ordinary restart | No | Resume using the existing checkpoint |
| Interrupted database transaction | No | Restore processing and permit batch retry |
| Repeated file delivery | No | Allow duplicate protection to classify the delivery |
| Incompatible aggregation change | No | Establish a separate checkpoint generation |
| Suspected checkpoint corruption | No | Preserve the original and investigate recovery options |
| Replacement still within its rollback period | No | Retain both generations |
| Formally retired rehearsal | Only after approval | Confirm evidence retention and remove only the identified temporary resources |

Checkpoint deletion is appropriate only after the processing generation has been retired, rollback is no longer required and the recovery and evidence requirements have been satisfied.

## 14. Competing writers and database deadlocks

The batch application uses a transaction-level advisory lock to prevent competing writers from applying permanent changes simultaneously.

If a competing writer is rejected:

1. Identify the active ingestion applications.
2. Confirm the intended database and query generation.
3. Stop the unintended writer safely.
4. Allow the intended application to retry using its original checkpoint.
5. Reconcile database and checkpoint progress.

For a database timeout or deadlock, preserve the error message, investigate competing transactions and confirm rollback before retrying.

Do not disable duplicate protection, constraints or transaction safeguards to force processing.

## 15. Finance reconciliation

Compare eligible purchase activity against the scoreboard for the same business day.

Investigate purchases with missing financial information separately.

Obtain an independent Finance total covering the same period and agreed transaction definitions before declaring financial agreement.

Internal scoreboard consistency cannot independently establish completed payments or recognised revenue.

## 16. Incident closure

Close an incident when:

- Incoming activity is processing normally.
- Delivered and processed source occurrences reconcile.
- Accepted identifiers remain unique.
- Scoreboard differences are zero.
- No overdue files remain.
- The intended reporting version is available.
- The incident timeline and response are recorded.
- Outstanding corrective actions have named owners.

Preserve the required incident evidence without retaining passwords or unnecessary customer information in committed documentation.