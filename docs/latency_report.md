# Landed-to-queryable freshness report

## Target

Nana requires shopper activity to become queryable within 30 seconds of a completed file landing.

Every measured file must meet the target, and the published scoreboard must agree with accepted shopper activity.

## Method

- **Hardware / container spec:** Spark 4.1.3 running locally with two CPUs, 4 GiB container memory and 2 GiB driver memory. PostgreSQL 16.16 stored the shopper events and scoreboard.
- **What was timed, from which event to which event:** I measured elapsed time from immediately before a completed file was renamed into the landing directory until a separate database connection could retrieve an accepted event from that file and confirm that the published scoreboard matched accepted activity by category and minute.
- **Runs, warm or cold, and which figure is reported:** One warm streaming run covering ten files and 658 source records. I reported the median, nearest-rank p95 and worst observed freshness across the ten files.
- **How to reproduce:** Start the streaming application, establish a reconciled baseline and deliver ten previously unprocessed files through the freshness observer.

The streaming application checked for new files every three seconds and admitted a maximum of ten files per micro-batch. The observer delivered one file every three seconds and checked database visibility every 0.5 seconds using a monotonic clock.

The 30-minute late-arrival threshold concerns the age of shopper activity. The 30-second freshness target measures processing time after a file lands. These are separate measurements.

### Reproduction instructions

Use a separate test environment with an established streaming checkpoint, one query generation and no outstanding files. Keep other file producers stopped during the measurement.

The original experiment followed the processing of 65 original generator batches and a 32-file replay. Its starting database contained 7,729 processed source occurrences.

Start the streaming application in the first terminal if it is not already running.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

In a second terminal, confirm that the existing files have completed processing.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Confirm that Spark and the database are aligned, with no outstanding files.

Read the current processed source count.

```powershell
$baseline = docker compose exec -T db sh -c `
    'psql -X -qAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT coalesce(sum(source_rows), 0) FROM streaming.processed_batches"'

if ($LASTEXITCODE -ne 0 -or "$baseline" -notmatch '^\d+$') {
    throw 'Unable to establish the database baseline'
}

$baseline = [long]$baseline
```

For a reproduction following the first 65 original generator batches, generate 75 batches in a separate directory. The observer skips the first 65 and delivers the next ten.

```powershell
$skip = 65
$files = 10

$freshnessTrial = Join-Path $env:TEMP (
    "kk5b_freshness_" + [guid]::NewGuid().ToString("N")
)

New-Item -ItemType Directory -Path $freshnessTrial |
    Out-Null

python .\event_generator.py `
    --cohort cohort_1 `
    --out "$freshnessTrial" `
    --no-wait `
    --max-batches ($skip + $files)

if ($LASTEXITCODE -ne 0) {
    throw 'Freshness source generation failed'
}
```

Run the observer from the same terminal.

```powershell
docker compose run --rm --no-deps -T `
    -v "${PWD}/tests:/opt/kloudkart/tests:ro" `
    -v "${freshnessTrial}:/opt/kloudkart/freshness_source:ro" `
    spark python3 -u `
    /opt/kloudkart/tests/measure_freshness.py `
    --source /opt/kloudkart/freshness_source `
    --skip $skip `
    --files $files `
    --baseline $baseline `
    --interval 3 `
    --poll 0.5 `
    --target 30 `
    --timeout 120
```

For a different starting point, set the skip value to the number of original generator batches already consumed. Replayed files do not advance the original generator sequence.

The observer checks the starting source count, streaming query identity, additional source occurrences and scoreboard reconciliation.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---:|---:|---:|---|
| Normal delivery, one file every three seconds | 1 warm run, 10 files | 2.130 s | 2.645 s | 2.645 s | Yes |

All ten files became queryable within 30 seconds. The slowest observation was 27.355 seconds below the target.

| File sequence | Source records | Freshness |
|---|---:|---:|
| 000099 | 91 | 2.559 s |
| 000100 | 72 | 2.593 s |
| 000101 | 83 | 2.645 s |
| 000102 | 60 | 2.176 s |
| 000103 | 64 | 2.046 s |
| 000104 | 65 | 2.560 s |
| 000105 | 59 | 2.085 s |
| 000106 | 40 | 2.051 s |
| 000107 | 81 | 2.045 s |
| 000108 | 43 | 2.041 s |
| Total | 658 | |

All 658 additional source occurrences reconciled. The streaming query retained its identity, and the published scoreboard agreed with independently aggregated accepted events.

No file exceeded the freshness target.

## Before / after

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Processed source occurrences | 7,729 | 8,387 | +658 |
| Committed batches | 13 | 23 | +10 |
| Unaccounted source occurrences | 0 | 0 | 0 |
| Streaming query generations | 1 | 1 | 0 |
| Physical landing files | 97 | 107 | +10 |

The application processed all ten additional files using the existing checkpoint and database.

The processing configuration remained unchanged throughout the measurement.

## Caveats

- The streaming application was already running. Application startup and incident recovery time were excluded.
- Database polling introduces observation delay. The recorded times include the wait until the next successful check.
- Freshness was measured per file. The observer requires at least one accepted event from each measured file. Files containing only rejected or repeated records require a separate completion check.
- With ten observations, the nearest-rank p95 equals the worst observation.
- The measured files contained between 40 and 91 records each.
- This experiment demonstrates normal-delivery freshness on the stated hardware. The separate load test examines higher arrival rates.