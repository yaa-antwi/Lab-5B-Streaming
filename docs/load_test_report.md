# Streaming load test report

## Target

Determine how much incoming shopper activity the pipeline can process while keeping Nana's scoreboard within 30 seconds of file arrival.

Identify the workload at which freshness fails and verify that increased demand does not introduce missing records, duplicate events or incorrect scoreboard counts.

## Method

- **Hardware / container spec:** Spark 4.1.3 running in local mode with two CPUs, 4 GiB container memory and 2 GB driver memory. PostgreSQL 16.16 used 256 MB shared buffers and 4 MB work memory. The generator ran on the host machine.
- **What was timed, from which event to which event:** Elapsed time from publishing a completed CSV into the isolated landing directory until its committed records became visible through the raw event or quarantine table. The database applies event and scoreboard changes in the same transaction. Scoreboard accuracy was independently verified after processing.
- **Runs, warm or cold, and which figure is reported:** Seven historical workloads using cohort_1, each requesting 60 seconds of generation. Every workload started with a separate database, landing directory, checkpoint and Spark application. The first micro-batch was included. Results report the median, nearest-rank p95 and worst observed freshness.
- **Configuration:** Three-second triggers, ten files per trigger, a 30-minute late-arrival threshold and a one-second polling interval. The runner allowed up to 180 seconds for outstanding records to clear.
- **Additional resource measurements:** Two subsequent isolated workloads at 26 and 79 requested events per second sampled Spark and PostgreSQL CPU and memory consumption. Both requested 60 seconds of generation and collected 23 resource samples. The same two-CPU and 4 GiB Spark allocation was used.
- **How to reproduce:** Start the database and Spark containers, leave the normal streaming application stopped and run the historical load-test commands from the project root.

Historical normal-demand command:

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

The historical runner creates and removes its own test resources and checks the original database counts and file metadata after each workload.

The additional normal-demand resource measurement was executed using:

```powershell
python .\tests\run_load_test.py --cohort cohort_1 --rate 26 --seconds 60
```

The additional triple-demand resource measurement was executed using:

```powershell
python .\tests\run_load_test.py --cohort cohort_1 --rate 79 --seconds 60
```

The two additional workloads were executed sequentially. The revised runner sampled Docker resource consumption during processing and checked temporary resource cleanup and the original database and file baselines.

## Results

### Historical seven-workload benchmark

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---:|---:|---:|---|
| 26 events/s | 1 run, 20 files | 4.891 s | 13.028 s | 13.163 s | Yes |
| 79 events/s | 1 run, 61 files | 5.148 s | 15.111 s | 16.970 s | Yes |
| 130 events/s | 1 run, 99 files | 6.141 s | 13.052 s | 15.511 s | Yes |
| 260 events/s | 1 run, 200 files | 15.908 s | 18.346 s | 21.183 s | Yes |
| 320 events/s | 1 run, 245 files | 21.310 s | 26.874 s | 28.914 s | Yes |
| 440 events/s | 1 run, 334 files | 32.753 s | 52.971 s | 55.497 s | No |
| 500 events/s | 1 run, 379 files | 48.406 s | 73.478 s | 75.842 s | No |

The corresponding throughput and backlog measurements were:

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

The highest passing workload in the historical benchmark was 320 requested events per second. At 440 events per second, 193 of 334 files exceeded the target. At 500 events per second, 325 of 379 files exceeded it.

The observed one-minute freshness boundary lies between 320 and 440 requested events per second.

The historical source reconciliation and scoreboard results were:

| Requested events/s | Generated rows | Committed rows | Unaccounted rows | Scoreboard differences |
|---:|---:|---:|---:|---:|
| 26 | 1,622 | 1,622 | 0 | 0 |
| 79 | 4,837 | 4,837 | 0 | 0 |
| 130 | 7,805 | 7,805 | 0 | 0 |
| 260 | 15,639 | 15,639 | 0 | 0 |
| 320 | 19,244 | 19,244 | 0 | 0 |
| 440 | 26,466 | 26,466 | 0 | 0 |
| 500 | 30,000 | 30,000 | 0 | 0 |

All seven historical workloads preserved valid event uniqueness and reconciled the published scoreboard against independently aggregated valid events.

### Additional normal and triple-demand measurements

These two tests were executed after the historical seven-workload benchmark. They used the revised runner with resource monitoring enabled.

| Measurement | Normal demand | Triple demand |
|---|---:|---:|
| Requested events/s | 26 | 79 |
| Achieved generator events/s | 25.88 | 78.06 |
| Processing events/s during delivery | 24.25 | 74.43 |
| End-to-end events/s | 24.32 | 73.26 |
| Generation time | 62.686 s | 61.962 s |
| Total time | 66.688 s | 66.030 s |
| Generated rows | 1,622 | 4,837 |
| Committed rows | 1,622 | 4,837 |
| Files delivered | 20 | 61 |
| Files measured | 20 | 61 |
| Backlog at delivery end | 102 | 225 |
| Backlog clearance time | 4.002 s | 4.068 s |
| Final backlog | 0 | 0 |
| Median freshness | 12.530 s | 7.019 s |
| p95 freshness | 21.300 s | 18.345 s |
| Worst freshness | 24.298 s | 21.103 s |
| Freshness target misses | 0 | 0 |
| Duplicate rows | 6 | 26 |
| Conflicting rows | 4 | 12 |
| Quarantined rows | 7 | 22 |
| Valid events retained | 1,601 | 4,764 |
| Scoreboard differences | 0 | 0 |
| Overall load test | PASS | PASS |

Both workloads met the 30-second freshness requirement. Every delivered file was measured, all generated source rows were accounted for by database batch reconciliation, and both workloads cleared their remaining backlog.

The database classifies each incoming source occurrence into one of four outcomes: new event, duplicate, conflict or quarantine. The database checks that the four outcomes account for every source occurrence before committing the batch.

Cumulative `new_events` and final retained `valid_events` are different measurements. When an event ID becomes disputed, previously accepted versions are withdrawn from the valid-events view.

The normal workload reported a difference of four between cumulative new events and retained valid events, matching its four reported conflicts. The triple workload reported a difference of thirteen against twelve reported conflicts. Its temporary test database was removed after successful execution, so the individual record responsible for the additional difference of one cannot be independently traced from the retained results.

Both source reconciliation checks passed. This qualification is retained to avoid presenting cumulative batch classifications as an exact count of final retained events.

### Additional CPU and memory measurements

Spark was allocated two CPUs and 4 GiB of memory for both workloads.

| Resource measurement | Normal demand | Triple demand |
|---|---:|---:|
| Spark mean sampled CPU | 164.25% | 147.21% |
| Spark peak sampled CPU | 204.42% | 203.56% |
| Spark mean CPU allocation used | 82.13% | 73.61% |
| Spark peak sampled memory | 1,148.93 MiB | 1,337.34 MiB |
| Spark observed memory headroom | 2,947.07 MiB | 2,758.66 MiB |
| Spark samples | 23 | 23 |
| Observation period | 63.921 s | 66.351 s |
| PostgreSQL mean sampled CPU | 19.59% | 17.86% |
| PostgreSQL peak sampled CPU | 42.15% | 42.25% |
| PostgreSQL peak sampled memory | 77.27 MiB | 83.64 MiB |
| PostgreSQL samples | 23 | 23 |
| Resource sample errors | 0 | 0 |

The normal workload used an average of 82.13% of the allocated Spark CPU capacity. Triple demand used 73.61%.

Peak sampled Spark memory increased from 1,148.93 MiB to 1,337.34 MiB while the allocation remained 4,096 MiB. The corresponding observed memory headroom was 2,947.07 MiB and 2,758.66 MiB.

The measurements show that CPU was under greater pressure than memory during these two short workloads. The peak sampled CPU values slightly exceeded 200%, the nominal two-core allocation expressed as a percentage. These are retained as reported Docker measurements rather than capped.

PostgreSQL resource consumption remained comparatively stable across the two workloads.

Both additional resource tests reported zero sampling errors, successful removal of their temporary Spark containers, databases and directories, and preservation of the original database and file baselines.

## Before / after

### Historical normal versus triple demand

| Query / stage | Before: 26 events/s | After: 79 events/s | Change |
|---|---:|---:|---:|
| Achieved generator rate | 25.71 events/s | 77.59 events/s | +51.88 events/s |
| Median freshness | 4.891 s | 5.148 s | +0.257 s |
| p95 freshness | 13.028 s | 15.111 s | +2.083 s |
| Worst freshness | 13.163 s | 16.970 s | +3.807 s |
| Files exceeding 30 seconds | 0 | 0 | 0 |
| Scoreboard differences | 0 | 0 | 0 |

### Additional resource comparison

| Query / stage | Normal | Triple | Change |
|---|---:|---:|---:|
| Generated rows | 1,622 | 4,837 | +3,215 |
| End-to-end throughput | 24.32 events/s | 73.26 events/s | +201.2% |
| Spark mean CPU | 164.25% | 147.21% | -17.04 percentage points |
| Spark peak CPU | 204.42% | 203.56% | -0.86 percentage points |
| Spark peak memory | 1,148.93 MiB | 1,337.34 MiB | +188.41 MiB |
| Observed memory headroom | 2,947.07 MiB | 2,758.66 MiB | -188.41 MiB |
| Worst freshness | 24.298 s | 21.103 s | -3.195 s |
| Backlog clearance | 4.002 s | 4.068 s | +0.066 s |

The additional tests processed approximately three times as many source records in approximately the same total runtime without changing the allocated CPU or memory.

The lower average CPU measurement at triple demand does not prove that increasing demand reduces CPU requirements. These are individual short-duration samples and may be influenced by batch composition and processing timing.

## Caveats

- Each historical workload ran once with approximately one minute of generation. The results establish short-duration performance rather than indefinite sustained capacity.
- Each historical workload included initial micro-batch processing overhead. The separate landed-to-queryable freshness report covers an already-running application.
- The additional resource tests used a different runner and measurement setup from the historical seven-workload benchmark. Their latency figures must not be substituted for the original seven benchmark results.
- Database polling introduces observation delay.
- The ten-file admission limit may constrain throughput. The experiments do not isolate its contribution from parsing, database writes or other processing costs.
- The generator approached the requested rates in both historical and additional tests. The additional tests achieved 25.88 events/s against 26 requested and 78.06 events/s against 79 requested.
- CPU and memory peaks are sampled observations, not guaranteed absolute peaks.
- PostgreSQL resource measurements cover the entire database container, not only the isolated test database.
- Resource monitoring covers workload processing and completion, not application startup.
- The measured freshness boundary applies to this hardware allocation, file distribution and processing configuration. The highest passing historical workload was 320 events/s, while 440 events/s failed.
- The additional triple-demand test passed with 4,837 generated and committed rows, but its final retained valid-event count differs from cumulative new-event classification by thirteen. Source reconciliation passed; the individual-record explanation for the additional difference of one was not recoverable after temporary database cleanup.
- The tests do not establish the maximum possible capacity of Spark or the performance of an alternative processing engine.