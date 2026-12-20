# Landed-to-queryable freshness report

## Target

Nana needs incoming shopper activity to be queryable within 30 seconds of a completed file landing.

Every measured file must meet the target while the published scoreboard remains consistent with accepted events.

## Method

- **Hardware / container spec:** Spark 4.1.3 running locally with two CPUs, 4 GB container memory and 2 GB driver memory. PostgreSQL 16 stores the events and scoreboard. A separate Python observer checks database visibility.
- **What was timed, from which event to which event:** Elapsed time from immediately before a completed file was renamed into the landing directory until an independent database connection could query an accepted event from that file and confirm that the published scoreboard matched accepted events by category and minute.
- **Runs, warm or cold, and which figure is reported:** One warm streaming run covering ten files and 658 source records. Files arrived three seconds apart. The streaming trigger was three seconds, with a maximum of ten files per micro-batch. The observer checked every 0.5 seconds using a monotonic clock. Results report the median, nearest-rank p95 and worst observed freshness.
- **How to reproduce:** Start the streaming job with the existing checkpoint and allow the previous ingestion and replay workload to finish. Use an equivalent test environment containing 7,729 processed source occurrences and the first 65 original generator batches.

Start the streaming application if it is not already running.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Generate the continuation in a separate directory.

```powershell
$freshnessTrial = Join-Path $env:TEMP (
    "kk5b_freshness_" + [guid]::NewGuid().ToString("N")
)

New-Item -ItemType Directory -Path $freshnessTrial |
    Out-Null

python .\event_generator.py `
    --cohort cohort_1 `
    --out "$freshnessTrial" `
    --no-wait `
    --max-batches 75
```

Run the observer from a second terminal. It skips the original 65 generator batches and delivers the next ten files under new filenames.

```powershell
docker compose run --rm --no-deps -T `
    -v "${PWD}/tests:/opt/kloudkart/tests:ro" `
    -v "${freshnessTrial}:/opt/kloudkart/freshness_source:ro" `
    spark python3 -u `
    /opt/kloudkart/tests/measure_freshness.py `
    --source /opt/kloudkart/freshness_source `
    --skip 65 `
    --files 10 `
    --baseline 7729 `
    --interval 3 `
    --poll 0.5 `
    --target 30 `
    --timeout 120
```

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---:|---:|---:|---|
| Normal feed, one file every three seconds | 10 files | 2.130 s | 2.645 s | 2.645 s | Yes |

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

All 658 additional source records reconciled. The streaming query retained its identity and the published scoreboard matched the independently calculated category-minute counts at observation.

The before-and-after inspection established the following:

| Measurement | Before | After |
|---|---:|---:|
| Processed source occurrences | 7,729 | 8,387 |
| Unaccounted source occurrences | 0 | 0 |
| Streaming query generations | 1 | 1 |
| Outstanding files | 0 | 0 |

The measurement used the existing processing configuration throughout. No performance tuning was applied between observations.

## Before / after

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Processed source occurrences | 7,729 | 8,387 | +658 |
| Unaccounted source occurrences | 0 | 0 | 0 |
| Streaming query generations | 1 | 1 | 0 |
| Outstanding files | 0 | 0 | 0 |
| Scoreboard consistency | Baseline | Independently reconciled | Preserved |

The additional 658 source occurrences were processed without creating another streaming query generation or leaving unaccounted source records.

## Caveats

- The streaming application was already running. Startup and recovery time were excluded.
- Polling introduces an observation delay, so reported freshness includes the time until the next successful database check.
- The observer requires at least one accepted event from each measured file. Files containing only rejected or repeated records require a separate completion check.
- With ten observations, the nearest-rank p95 equals the worst result.
- These measurements cover normal arrivals of 40 to 91 records per file. Higher arrival rates require the separate load test.
- This was one warm run and does not establish long-duration performance.
- The result applies to the stated local resource allocation and processing configuration. It should not be presented as a measurement of a larger production environment.