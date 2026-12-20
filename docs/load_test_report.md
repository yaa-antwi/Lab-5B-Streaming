# Streaming load test report

## Target

Determine how much incoming shopper activity the pipeline can process while keeping Nana's scoreboard within 30 seconds of file arrival.

Identify the workload at which freshness fails and verify that increased demand does not introduce missing records, duplicate events or incorrect scoreboard counts.

## Method

- **Hardware / container spec:** Spark 4.1.3 running in local mode with two CPUs, 4 GiB container memory and 2 GB driver memory. PostgreSQL 16.16 used 256 MB shared buffers and 4 MB work memory. The generator ran on the host machine.
- **What was timed:** Elapsed time from publishing a completed CSV into the isolated landing directory until its committed records became visible through the raw event or quarantine table. The database applies event and scoreboard changes in the same transaction. Scoreboard accuracy was independently verified after processing.
- **Runs:** Seven workloads using cohort_1, each requesting 60 seconds of generation. Every workload started with a separate database, landing directory, checkpoint and Spark application. The first micro-batch was included.
- **Configuration:** Three-second triggers, ten files per trigger, a 30-minute late-arrival threshold and a one-second polling interval. The runner allowed up to 180 seconds for outstanding records to clear.
- **Reported figures:** Requested and achieved event rates, median freshness, nearest-rank p95, worst freshness, outstanding records and completion time. A workload fails freshness if any measured file exceeds 30 seconds or an expected observation is missing.

The normal workload was estimated from 4,718 records generated across 60 files at three-second intervals, equivalent to approximately 26 events per second. The triple-volume workload was rounded to 79 events per second.

To reproduce, start the database and Spark containers, leave the normal streaming application stopped and run the following command from the project root.

```powershell
python .\tests\run_load_test.py `
    --cohort cohort_1 `
    --rate 26 `
    --seconds 60 `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30 `
    --target 30 `
    --poll 1 `
    --drain-timeout 180 `
    --startup-timeout 120
```

Repeat sequentially with `--rate` set to 79, 130, 260, 320, 440 and 500. Keep all other settings unchanged.

The runner creates and removes its own test resources and checks the original database counts and file metadata after each workload.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| 26 events/s | 1 run, 20 files | 4.891 s | 13.028 s | 13.163 s | Yes |
| 79 events/s | 1 run, 61 files | 5.148 s | 15.111 s | 16.970 s | Yes |
| 130 events/s | 1 run, 99 files | 6.141 s | 13.052 s | 15.511 s | Yes |
| 260 events/s | 1 run, 200 files | 15.908 s | 18.346 s | 21.183 s | Yes |
| 320 events/s | 1 run, 245 files | 21.310 s | 26.874 s | 28.914 s | Yes |
| 440 events/s | 1 run, 334 files | 32.753 s | 52.971 s | 55.497 s | No |
| 500 events/s | 1 run, 379 files | 48.406 s | 73.478 s | 75.842 s | No |

| Requested events/s | Achieved events/s | End-to-end events/s | Outstanding records | Time to confirm completion | Files over 30 s |
|---:|---:|---:|---:|---:|---:|
| 26 | 25.71 | 25.29 | 0 | 1.061 s | 0 |
| 79 | 77.59 | 74.70 | 312 | 2.414 s | 0 |
| 130 | 128.38 | 120.93 | 348 | 3.741 s | 0 |
| 260 | 259.19 | 198.22 | 3,894 | 18.557 s | 0 |
| 320 | 317.56 | 214.40 | 7,078 | 29.159 s | 0 |
| 440 | 437.64 | 229.59 | 14,125 | 54.801 s | 193 |
| 500 | 494.05 | 222.77 | 19,543 | 73.946 s | 325 |

The pipeline met the freshness target at normal and triple demand. At triple demand, all 61 files became visible within 16.970 seconds.

The highest passing workload was 320 requested events per second. At 440 events per second, 193 of 334 files exceeded the target. At 500 events per second, 325 of 379 files exceeded it.

The observed one-minute freshness boundary lies between 320 and 440 requested events per second.

| Requested events/s | Generated rows | Committed rows | Unaccounted rows | Scoreboard differences |
|---:|---:|---:|---:|---:|
| 26 | 1,622 | 1,622 | 0 | 0 |
| 79 | 4,837 | 4,837 | 0 | 0 |
| 130 | 7,805 | 7,805 | 0 | 0 |
| 260 | 15,639 | 15,639 | 0 | 0 |
| 320 | 19,244 | 19,244 | 0 | 0 |
| 440 | 26,466 | 26,466 | 0 | 0 |
| 500 | 30,000 | 30,000 | 0 | 0 |

All seven workloads preserved valid event uniqueness and reconciled the published scoreboard against independently aggregated valid events.

## Before / after

The comparison below holds processing resources and configuration constant while changing incoming demand.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Requested workload | 26 events/s | 79 events/s | +53 events/s |
| Median freshness | 4.891 s | 5.148 s | +0.257 s |
| p95 freshness | 13.028 s | 15.111 s | +2.083 s |
| Worst freshness | 13.163 s | 16.970 s | +3.807 s |
| Files exceeding 30 seconds | 0 | 0 | 0 |
| Scoreboard differences | 0 | 0 | 0 |

Tripling demand preserved freshness and correctness during the measured workload. At higher demand, the growing backlog became the main operational concern.

At 500 events per second, 19,543 records remained outstanding when delivery ended. Although all records were eventually processed, the resulting delay made the scoreboard unsuitable for timely promotional decisions.

## Caveats

- Each workload ran once with approximately one minute of generation. The results establish short-duration performance rather than indefinite sustained capacity.
- Each workload included initial micro-batch processing overhead. The separate freshness report covers an already-running application.
- Database polling adds observation delay. The requested polling interval excludes the time spent executing the checks.
- The ten-file admission limit may constrain throughput. The experiments do not isolate its contribution from parsing, database writes or other processing costs.
- The generator approached every requested rate. The highest tested failure was a processing and freshness limitation under the current configuration.
- The measured boundary applies to this hardware allocation, file distribution and processing configuration.