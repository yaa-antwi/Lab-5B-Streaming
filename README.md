# Kloud Kart Live Shopper Activity

Module 5B · Streaming Data Engineering  
Cohort: `cohort_1`

## Overview

Nana needs a reliable view of shopper activity during promotions.
Incoming activity must become queryable within 30 seconds without
re-uploaded records inflating the scoreboard.

This project processes incoming shopper events continuously,
preserves event history, quarantines malformed records and publishes
views, cart additions and purchases by minute and category.

The same streaming application supports completed CSV files and
Kafka messages.

## Results

| Measure | Result |
|---|---:|
| Initial files inspected | 60 |
| Initial source records | 4,718 |
| Initial accepted events | 4,647 |
| Folder replay occurrences tested | 2,496 |
| Additional accepted events from folder replay | 0 |
| Median measured freshness | 2.130 seconds |
| p95 measured freshness | 2.645 seconds |
| Worst measured freshness | 2.645 seconds |
| Freshness target misses | 0 of 10 |
| Freshness alert detected | 32.8 seconds |
| Kafka messages initially processed | 344 |
| Kafka messages replayed | 344 |
| Additional accepted events from Kafka replay | 0 |
| Additional purchases from Kafka replay | 0 |

The initial profiling workload, subsequent deliveries, replay
exercises and isolated incident drills have separate measurement
boundaries.

## Architecture

The streaming application reads completed CSV files or Kafka
messages, applies shared parsing and validation rules, and transfers
each micro-batch into PostgreSQL.

PostgreSQL applies the event history, quarantine, scoreboard and
batch reconciliation changes within one transaction.

| Component | Responsibility |
|---|---|
| Event generator | Produce cohort-specific shopper activity |
| Landing directory | Receive completed CSV files |
| Redpanda | Provide the optional Kafka-compatible queue |
| Spark Structured Streaming | Detect and process incoming events continuously |
| PostgreSQL | Maintain event history, quarantine and scoreboard counts |
| Spark checkpoints | Retain streaming progress across restarts |
| Freshness monitor | Detect overdue landed files |
| Mailpit | Display alert and recovery messages |
| Scoreboard receipt | Reconstruct and verify a selected scoreboard entry |

## Project structure

| Location | Purpose |
|---|---|
| `common/` | Shared source reading, transformation, Spark session and file completion logic |
| `jobs/` | Source inspection, profiling, investigation, ingestion and monitoring |
| `sql/` | Database objects, transactional writes, permissions and reporting views |
| `tests/` | Integrity tests, measurements and isolated incident rehearsals |
| `reports/` | Scoreboard receipt application |
| `docs/` | Findings, measurements, operating instructions and client deliverables |
| `docs/decisions/` | Architecture decision records |
| `spark/` | Spark image configuration |
| `event_generator.py` | Supplied event generator |
| `docker-compose.yml` | Local services and resource limits |
| `.env.example` | Configuration template without credentials |

## Prerequisites

- Docker Desktop or Docker Engine with Compose v2.
- Python 3 for the supplied event generator and host-side tests.
- PowerShell for the commands below.
- Git.

The measured Spark configuration used two CPUs, 4 GiB of container
memory and 2 GiB of driver memory.

The environment uses Spark 4.1.3 and PostgreSQL 16.

The supplied Spark image includes the Kafka connector and the
PostgreSQL Python driver.

Run commands from the repository root.

## 1. Configure the environment

Create the local configuration once.

```powershell
if (-not (Test-Path .\.env)) {
    Copy-Item .\.env.example .\.env
}
```

Set the database credentials in `.env`.

The application uses the restricted writer account.

| Setting | Purpose |
|---|---|
| `POSTGRES_DB` | Analytics database |
| `POSTGRES_USER` | Database administrator |
| `POSTGRES_PASSWORD` | Administrator password |
| `PGDATABASE` | Application database |
| `PGUSER` | `kk5b_writer` |
| `PGPASSWORD` | Streaming writer password |
| `LANDING_DIR` | Host landing directory |
| `CHECKPOINT_DIR` | Host checkpoint directory |
| `SPARK_CPUS` | Spark CPU allowance |
| `SPARK_MEM_LIMIT` | Spark container memory |
| `SPARK_DRIVER_MEMORY` | Spark driver memory |

Keep `.env` outside version control. Use separate administrator,
writer and reader passwords.

Validate the configuration.

```powershell
docker compose config --quiet
```

## 2. Build and start the services

```powershell
docker compose build spark

docker compose up -d --wait db spark

docker compose ps
```

The Spark service provides the execution environment. Job 04 starts
the streaming application separately.

## 3. Install the database objects

Run these steps against a fresh analytics database.

Do not reinstall the initial schema over an existing populated
database during recovery.

```powershell
$installationFiles = @(
    '.\sql\01_streaming_schema.sql',
    '.\sql\02_apply_batch.sql',
    '.\sql\03_runtime_permissions.sql',
    '.\sql\04_scoreboard_receipt_views.sql'
)

foreach ($file in $installationFiles) {

    if (-not (Test-Path -LiteralPath $file)) {
        throw "Missing installation file: $file"
    }

    Get-Content -LiteralPath $file -Raw |
        docker compose exec -T db sh -c `
        'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'

    if ($LASTEXITCODE -ne 0) {
        throw "Installation failed: $file"
    }
}
```

Assign the writer and reader passwords interactively.

```powershell
docker compose exec db sh -c `
    'psql -X -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Inside PostgreSQL, run:

```sql
\password kk5b_writer
\password kk5b_reader
\q
```

Use the writer password configured in the local `.env` file.

Recreate the Spark service if its environment settings changed.

```powershell
docker compose up -d --no-deps --force-recreate spark
```

### Database roles

| Role | Responsibility |
|---|---|
| `kloudkart` | Database administration and installation |
| `kk5b_writer` | Restricted streaming ingestion |
| `kk5b_analyst` | Read-only reporting permissions |
| `kk5b_reader` | Analyst login inheriting reporting permissions |

The reader can query approved reporting views. Direct access to
raw events, quarantine, internal scoreboard tables and processed
batches is restricted.

Verify the application connection.

```powershell
docker compose exec spark python3 -c "import psycopg; c=psycopg.connect(connect_timeout=5); print(c.execute('SELECT current_user, current_database()').fetchone()); c.close()"
```

The expected application account is `kk5b_writer`.

## 4. Generate and inspect the initial source

Use a fresh landing directory for the initial profiling exercise.
Keep the streaming application stopped during source profiling.

```powershell
python .\event_generator.py `
    --cohort cohort_1 `
    --out .\landing `
    --no-wait `
    --max-batches 60
```

Run the source inspection and profiling jobs.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/01_inspect_source_schema.py
```

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/02_profile_source_data.py
```

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/03_investigate_source_findings.py
```

The recorded initial source contained 60 files and 4,718 data
records. Two files had no header. Ten records were structurally
short and twelve records contained quoted commas.

The shared reader supports the standard twelve-field layout
and the extended layout containing `ab_variant`.

The initial source reconciliation and ranked risks are documented
in [Data findings](docs/data_findings.md).

## 5. Run the streaming application

### Rollback-only validation

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --check-only
```

This exercises the folder transformation and database transaction
without retaining the validation writes.

### Continuous folder ingestion

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --source folder `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Leave the application running while new files arrive.

In a separate terminal, the supplied generator can produce a
normally paced feed.

```powershell
python .\event_generator.py `
    --cohort cohort_1 `
    --out .\landing
```

The application processes newly discovered files continuously.

Use a controlled workload when reproducing measurements. Starting
another generator run against a populated directory changes the
workload and may introduce repeated event identifiers.

### Processing rules

- Read the source through an explicit schema.
- Preserve source provenance and the original record.
- Quarantine malformed records with a rejection reason.
- Recognise repeated event payloads without increasing accepted counts.
- Exclude conflicting event identities from published activity.
- Classify arrivals delayed by more than 30 minutes as late.
- Apply eligible late events to their original event minute.
- Recalculate affected scoreboard groups when classifications change.
- Validate source counts before and after transformation.
- Commit database changes together with the batch reconciliation.
- Release cached DataFrames after each batch, including failure paths.

### Database objects

| Object | Purpose |
|---|---|
| `streaming.raw_events` | Event versions and processing status |
| `streaming.quarantine` | Rejected records and reasons |
| `streaming.processed_batches` | Query identity, batch identity and reconciled outcomes |
| `streaming.scoreboard_minute` | Stored minute and category counts |
| `streaming.valid_events` | Accepted events available for reporting |
| `streaming.live_scoreboard` | Published shopper activity |
| `streaming.receipt_events` | Approved event details for the scoreboard receipt |
| `streaming.receipt_batch_totals` | Restricted batch totals for reporting |
| `streaming.receipt_quarantine_totals` | Restricted quarantine totals for reporting |

## 6. Verify the results

Connect using the reader account.

```powershell
docker compose exec db psql `
    -X `
    -h 127.0.0.1 `
    -U kk5b_reader `
    -d kloudkart `
    -W
```

Inspect the published scoreboard.

```sql
SELECT
    minute_start,
    category,
    views,
    cart_adds,
    purchases
FROM streaming.live_scoreboard
ORDER BY minute_start DESC, category
LIMIT 20;
```

Check accepted event uniqueness.

```sql
SELECT
    count(*) AS accepted_events,
    count(DISTINCT event_id) AS unique_events
FROM streaming.valid_events;
```

Compare the published activity with accepted events.

```sql
SELECT
    (SELECT count(*)
     FROM streaming.valid_events) AS accepted_events,

    coalesce(sum(views), 0) AS views,

    coalesce(sum(cart_adds), 0) AS cart_additions,

    coalesce(sum(purchases), 0) AS purchases,

    coalesce(
        sum(views + cart_adds + purchases),
        0
    ) AS total_activity

FROM streaming.live_scoreboard;
```

Exit the database session.

```sql
\q
```

The recorded folder ingestion state after the freshness exercise
and alert demonstration was:

| Measure | Result |
|---|---:|
| Physical files | 108 |
| Committed batches | 24 |
| Source occurrences | 8,503 |
| Raw event versions | 5,943 |
| Accepted events | 5,908 |
| Unique accepted identifiers | 5,908 |
| Stored quarantine records | 31 |
| Views | 4,996 |
| Cart additions | 746 |
| Purchases | 166 |

The 5,908 accepted events reconcile to the published activity.

Source occurrence counts include repeated deliveries. Stored
event counts reflect event identity checks, exclusions and
quarantine handling.

## 7. Test duplicate safety and interrupted writes

Run the database integrity tests in an isolated environment.

```powershell
docker compose run --rm --no-deps -T `
    -v "${PWD}/sql:/opt/kloudkart/sql:ro" `
    -v "${PWD}/tests:/opt/kloudkart/tests:ro" `
    spark python3 /opt/kloudkart/tests/test_batch_integrity.py
```

The recorded test run passed 21 cases covering:

- Valid activity and purchase calculations.
- Duplicate events within a batch.
- Re-uploaded files and committed batch retries.
- Conflicting event versions and reversed arrival order.
- Malformed records and repeated malformed deliveries.
- Late arrivals and historical scoreboard corrections.
- Incomplete transfers and interrupted transactions.
- Competing writers and new checkpoint generations.

The test database was removed after execution.

A separate folder replay delivered 2,496 source occurrences.
Of these, 2,484 were duplicate occurrences and 12 were repeated
quarantine occurrences.

The stored raw events, accepted events, quarantine and scoreboard
contents remained unchanged.

## 8. Measure freshness

Freshness measures elapsed time between a file landing and its
records becoming queryable.

The recorded measurement used ten files containing 658 records.
Files arrived three seconds apart, and database visibility was
checked every 0.5 seconds.

| Runs | Median | p95 | Worst | Target met? |
|---:|---:|---:|---:|---|
| 10 | 2.130 s | 2.645 s | 2.645 s | Yes |

Run the measurement utility with the streaming application active
and a separate source directory prepared for the exercise.

Inspect its supported arguments.

```powershell
docker compose run --rm --no-deps -T `
    -v "${PWD}/tests:/opt/kloudkart/tests:ro" `
    spark python3 `
    /opt/kloudkart/tests/measure_freshness.py `
    --help
```

Use the current committed source count as the baseline.
Do not reuse a previous baseline after additional ingestion.

See [Latency report](docs/latency_report.md) for the complete
measurement and reproduction procedure.

## 9. Run the isolated load test

Stop the normal streaming application before benchmarking.
Keep the database and Spark services available.

```powershell
python .\tests\run_load_test.py --help
```

Run the normal-volume workload.

```powershell
python .\tests\run_load_test.py `
    --cohort cohort_1 `
    --rate 26
```

Run the approximate triple-volume workload.

```powershell
python .\tests\run_load_test.py `
    --cohort cohort_1 `
    --rate 79
```

The load-test runner creates isolated processing resources and
checks the original environment.

Use the same resource limits and measurement duration when
comparing scenarios.

See [Load test report](docs/load_test_report.md) for requested
rates, achieved rates, latency and the observed capacity boundary.

See [ADR-004](docs/decisions/ADR-004-spark-justification.md) for
the sizing decision and consideration of a simpler implementation.

## 10. Monitor freshness

Start the alert service.

```powershell
docker compose --profile alerts up -d --no-deps mailpit
```

Run the monitor independently of the streaming application.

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

Open the local Mailpit inbox at <http://localhost:8025> when
using the supplied default port.

The monitor checks outstanding landed files against completed
streaming progress. An idle feed with no pending files does not
trigger a freshness incident.

Inspect file completion independently.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Inspect freshness without sending a message.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

The recorded incident produced an alert when the outstanding file
was 32.8 seconds old. The monitor sent a recovery notification after
processing resumed and the outstanding file count returned to zero.

The measured incident duration was 255.2 seconds.

The monitor state file uses temporary container storage. Recreating
the container can remove that state.

See [Freshness alert](docs/freshness_alert.md) for the decision,
response procedure and observed results.

## 11. Recover from an interruption

The normal folder checkpoint is held under:

```text
checkpoints/shopper_events/
```

Restart the same application with the same checkpoint after
investigating the interruption.

Check the query identity, committed batches, source reconciliation
and scoreboard before confirming recovery.

Do not delete checkpoints, truncate event tables or re-upload the
entire feed as the first recovery action.

### Incident rehearsals

Prepare an isolated rehearsal environment with:

```powershell
python .\tests\run_incident_drill.py --prepare
```

Each preparation creates a separate database, landing directory,
checkpoint directory and execution container.

Retain the generated manifest until the exercise and recovery
checks are complete.

| Exercise | Recorded outcome |
|---|---|
| Interrupted ingestion | 554 occurrences, 552 unique accepted events and 2 duplicates |
| Historical scoreboard rebuild | 28 original groups and 51 device-level groups |
| Scoreboard comparison | Zero differences after rolling up the revised groups |
| Subsequent duplicate delivery | 2 occurrences and 1 additional accepted purchase |
| Final migration reconciliation | 556 occurrences, 553 accepted events and 3 duplicates |

The migration rehearsal retained separate checkpoints for the
original and revised aggregations.

The revised scoreboard was rebuilt from accepted history and
checked against the original reporting totals before publication.

The migration-specific SQL and tests belong to the isolated
rehearsal. They are excluded from normal database installation.

Follow the [Runbook](docs/runbook.md) for recovery and switch-over
instructions.

See the [Post-mortem](docs/postmortem.md) for the incident timeline,
impact and follow-up actions.

## 12. Verify a scoreboard entry

The scoreboard receipt allows an analyst to select a category and
minute, reconstruct the activity and compare it with published
counts.

The local receipt application requires Psycopg 3 on the host.
Install the dependency if it is unavailable.

```powershell
python -m pip install "psycopg[binary]"
```

Start the local application using the configured database name
and published port.

```powershell
python .\reports\scoreboard_receipt.py `
    --database kloudkart `
    --db-port 5432
```

Enter the reader password when prompted.

Open <http://127.0.0.1:8765>.

The application discovers available categories and minutes from
the database. It uses the restricted reader login.

Run the receipt tests through the supplied Spark container.

```powershell
docker compose run --rm --no-deps -T `
    -v "${PWD}/reports:/opt/kloudkart/reports:ro" `
    -v "${PWD}/tests:/opt/kloudkart/tests:ro" `
    -w /opt/kloudkart `
    spark python3 -m unittest discover `
    -s tests `
    -p "test_scoreboard_receipt.py" `
    -v
```

All ten receipt tests passed.

The recorded database validation for phones and accessories at
23:08 UTC on 19 December 2026 reconstructed 1,452 accepted events
from 60 contributing files.

| Activity | Published | Reconstructed |
|---|---:|---:|
| Views | 1,233 | 1,233 |
| Cart additions | 179 | 179 |
| Purchases | 40 | 40 |
| Total | 1,452 | 1,452 |

See [Improvement beyond the brief](docs/improvement.md) for the
business value and implementation cost.

## 13. Optional Kafka queue integration

The same Job 04 supports folder and Kafka ingestion.

Use an isolated database and checkpoint directory when reproducing
the queue exercise against an existing populated project.

### Start the broker

```powershell
docker compose --profile kafka up -d --no-deps redpanda

docker compose --profile kafka exec -T redpanda `
    rpk cluster info
```

### Create a rehearsal topic

```powershell
$topic = "kk5b-shopper-events-$([guid]::NewGuid().ToString('N'))"

docker compose --profile kafka exec -T redpanda `
    rpk topic create "$topic" `
    --partitions 3 `
    --replicas 1 `
    --topic-config "retention.ms=604800000" `
    --topic-config "cleanup.policy=delete"

if ($LASTEXITCODE -ne 0) {
    throw 'Topic creation failed'
}

Write-Host 'Topic:' $topic
```

Inspect the configuration and initial offsets.

```powershell
docker compose --profile kafka exec -T redpanda `
    rpk topic describe "$topic"

docker compose --profile kafka exec -T redpanda `
    rpk topic describe "$topic" -p
```

The rehearsal uses three partitions, one replica and seven days
of configured retention.

### Prepare the isolated environment

Stop the normal streaming application before preparation.

```powershell
$preparation = python .\tests\run_incident_drill.py --prepare

$preparationExitCode = $LASTEXITCODE

$preparation

if ($preparationExitCode -ne 0) {
    throw 'Queue environment preparation failed'
}

$manifestLines = @(
    $preparation |
        Where-Object { $_ -match '^DRILL_MANIFEST=' }
)

if ($manifestLines.Count -ne 1) {
    throw 'Unable to locate the rehearsal manifest'
}

$manifestPath = (
    $manifestLines[0] -replace '^DRILL_MANIFEST=', ''
).Trim()

$environment = Get-Content `
    -LiteralPath $manifestPath `
    -Raw |
    ConvertFrom-Json

if (
    $environment.status -ne 'READY' -or
    $environment.run_id -notmatch '^[0-9a-f]{32}$' -or
    $environment.database -ne "kk5b_load_$($environment.run_id)" -or
    $environment.container -ne "kk5b-drill-$($environment.run_id)"
) {
    throw 'Unexpected rehearsal environment'
}

$container = $environment.container

Write-Host 'Container:' $container
Write-Host 'Database:' $environment.database
Write-Host 'Topic:' $topic
```

Retain these generated identifiers for the rehearsal.

### Start the queue consumer

```powershell
docker exec -it "$container" `
    spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --source kafka `
    --topic "$topic" `
    --trigger-seconds 3 `
    --late-minutes 30
```

The application obtains its internal broker address from
`KAFKA_BOOTSTRAP`.

Kafka processing uses a checkpoint under:

```text
shopper_events_kafka/<topic>/
```

The folder checkpoint remains separate.

### Publish the feed

Use another terminal and set `$topic` to the exact topic name
printed during creation.

The supplied generator requires `kafka-python` for queue delivery.

```powershell
python -m pip install kafka-python==3.0.11
```

Set the published broker address using the configured host port.

```powershell
$bootstrap = 'localhost:19092'

python .\event_generator.py `
    --cohort cohort_1 `
    --sink kafka `
    --bootstrap "$bootstrap" `
    --topic "$topic" `
    --max-batches 4 `
    --interval 3
```

The generator sends one CSV record per Kafka message, using the
session identifier as the key when available and the original
batch filename as a message header.

### Test restart and replay

1. Wait for all generated records to commit.
2. Record the query identity, execution identity, topic offsets,
   database counts and scoreboard contents.
3. Preserve the original messages in a separate replay directory,
   grouped by their `batch_file` headers without adding CSV headers.
4. Interrupt the isolated consumer after the committed batch.
5. Restart the same command with the same topic and checkpoint.
6. Confirm the query identity is unchanged and no existing events
   are added again.
7. Use the supplied generator to replay the captured records.
8. Reconcile the additional source occurrences against duplicate,
   conflict and quarantine outcomes.
9. Compare event history and every scoreboard group before and
   after replay.

For a directory containing the captured original messages, run:

```powershell
python .\event_generator.py `
    --replay "$replayDirectory" `
    --sink kafka `
    --bootstrap "$bootstrap" `
    --topic "$topic"
```

Use the captured records from the original delivery. Generating
another feed with the same cohort can produce different timestamps.

Inspect the final partition offsets.

```powershell
docker compose --profile kafka exec -T redpanda `
    rpk topic describe "$topic" -p
```

### Recorded queue results

| Measure | Initial delivery | After replay |
|---|---:|---:|
| Source occurrences | 344 | 688 |
| Duplicate occurrences | 0 | 344 |
| Raw event versions | 344 | 344 |
| Accepted events | 344 | 344 |
| Views | 291 | 291 |
| Cart additions | 43 | 43 |
| Purchases | 10 | 10 |
| Scoreboard groups | 17 | 17 |
| Scoreboard differences | 0 | 0 |

The restarted application retained its query identity and
received a new execution identity. Its checkpoint advanced from
commit 2 to commit 3 after replay.

The original database baseline, landing files and protected
checkpoint contents remained unchanged.

Manual interruption produced Py4J shutdown exceptions after
the relevant transactions committed. Recovery and replay checks
passed. A clean shutdown was not established by this exercise.

The queue exercise contained no malformed records. It established
duplicate safety for the records delivered and did not measure
queue throughput or end-to-end queue freshness.

See [ADR-006](docs/decisions/ADR-006-queue-swap.md) for the queue
decision, offset management, ordering, retention and migration
recommendation.

## 14. Architecture decisions

| Decision | Document |
|---|---|
| PostgreSQL transactional writes | [ADR-001](docs/decisions/ADR-001-postgresql-write-strategy.md) |
| Duplicate and replay safety | [ADR-002](docs/decisions/ADR-002-duplicate-and-replay-safety.md) |
| Late-arriving events | [ADR-003](docs/decisions/ADR-003-late-arriving-data.md) |
| Spark sizing and justification | [ADR-004](docs/decisions/ADR-004-spark-justification.md) |
| Freshness monitoring | [ADR-005](docs/decisions/ADR-005-freshness-monitoring.md) |
| Queue integration | [ADR-006](docs/decisions/ADR-006-queue-swap.md) |

## 15. Assessment documents

| Document | Purpose |
|---|---|
| [Data findings](docs/data_findings.md) | Source diagnosis and reconciliation |
| [Latency report](docs/latency_report.md) | Measured freshness against the 30-second target |
| [Load test report](docs/load_test_report.md) | Capacity, resource limits and workload measurements |
| [Freshness alert](docs/freshness_alert.md) | Alert configuration and recovery demonstration |
| [Runbook](docs/runbook.md) | Operating and incident recovery instructions |
| [Post-mortem](docs/postmortem.md) | Incident analysis and owned follow-up actions |
| [Business findings](docs/stage_9_business_findings.md) | Business interpretation of shopper activity |
| [Client memo](docs/client_memo.md) | Findings and recommendations for Nana |
| [Improvement](docs/improvement.md) | Scoreboard receipt and business value |

## 16. Operational safeguards

- Keep credentials out of source control.
- Use the restricted writer for ingestion and the reader for reporting.
- Preserve the existing checkpoint when restarting a compatible query.
- Use a separate checkpoint for a changed stateful aggregation.
- Keep load tests and incident rehearsals isolated.
- Reconcile source occurrences separately from accepted events.
- Confirm raw event identity and scoreboard contents after replay.
- Investigate unavailable Kafka offsets before attempting recovery.
- Avoid deleting database volumes or checkpoints during routine recovery.