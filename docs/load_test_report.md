# Streaming load test report

## Target

Determine how much incoming shopper activity the existing system can process while keeping Nana's scoreboard within 30 seconds of file arrival.

The test covers normal demand, approximately three times normal demand and progressively larger workloads until the freshness requirement fails.

Each workload must also account for every generated source occurrence, preserve accepted event uniqueness and reconcile the published scoreboard against accepted activity.

## Method

- **Hardware / container spec:** Spark 4.1.3 running locally with two CPUs, 4 GiB container memory and 2 GiB driver memory. PostgreSQL 16.16 used 256 MB shared buffers and 4 MB work memory. The generator ran on the host machine.
- **What was timed, from which event to which event:** I measured elapsed time from immediately before publishing a completed file into the isolated landing directory until its filename became visible through a committed raw event or quarantine record. Event and scoreboard changes are committed together. I independently reconciled the scoreboard after processing.
- **Runs, warm or cold, and which figure is reported:** Seven benchmark workloads, each requesting 60 seconds of generation. Each workload started a separate Spark application with an empty database, landing directory and checkpoint. Application startup completed before generation began. The first processing micro-batch was included. I reported the median, nearest-rank p95 and worst file freshness.
- **How to reproduce:** Start the database and Spark containers, stop the normal streaming application and run the isolated load-test commands from the project root.

The original 60-file sample contained 4,718 records. At the normal delivery interval of three seconds per file, this corresponds to approximately 26.21 events per second.

I selected 26 events per second as the normal-demand benchmark and 79 events per second as the approximate triple-demand benchmark. The higher workloads tested the effect of further increases in demand.

### Processing configuration

| Setting | Value |
|---|---|
| Cohort | cohort_1 |
| Spark CPUs | 2 |
| Spark container memory | 4 GiB |
| Spark driver memory | 2 GiB |
| Requested generation period | 60 seconds |
| Streaming trigger | 3 seconds |
| Maximum files per trigger | 10 |
| Late-arrival threshold | 30 minutes |
| Database polling interval | 1 second |
| Freshness target | 30 seconds |
| Maximum backlog clearance period | 180 seconds |
| Application startup timeout | 120 seconds |

Each workload used a separate database, landing directory, checkpoint and streaming application.

The runner compared the original database counts and protected file metadata before and after each test. Temporary test resources were removed after execution unless explicitly retained for investigation.

### Measurement definitions

| Measurement | Calculation |
|---|---|
| Requested events/s | Generator target supplied for the workload |
| Achieved events/s | Generated source occurrences divided by observed generation time |
| End-to-end events/s | Committed source occurrences divided by total observed workload time |
| File freshness | Time from file publication to observed database visibility |
| Outstanding records | Generated occurrences less committed occurrences at the end of delivery |
| Backlog clearance time | Time from the end of delivery until completion was confirmed |
| Freshness miss | A measured file taking more than 30 seconds to become visible |

### Reproduction instructions

Start the required services.

```powershell
docker compose up -d --wait db spark
```

Confirm the normal streaming application is stopped before beginning the isolated workload.

```powershell
docker compose top spark
```

Run the normal-demand workload.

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

Repeat the command sequentially with the following requested rates, leaving the remaining settings unchanged.

| Workload | Requested events/s |
|---|---:|
| Normal demand | 26 |
| Approximately triple demand | 79 |
| Increased demand | 130 |
| High demand | 260 |
| Stress test | 320 |
| Stress test | 440 |
| Stress test | 500 |

Allow each workload to finish and verify its cleanup before starting the next.

A workload exceeding the freshness target returns a failed freshness result. Review its source reconciliation, scoreboard verification and cleanup separately to distinguish a capacity failure from a processing failure.

The current runner also samples container resource consumption. Two additional resource-monitoring runs were completed using the following commands.

```powershell
python .\tests\run_load_test.py `
    --cohort cohort_1 `
    --rate 26 `
    --seconds 60
```

```powershell
python .\tests\run_load_test.py `
    --cohort cohort_1 `
    --rate 79 `
    --seconds 60
```

## Results

### Seven-workload benchmark

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---:|---:|---:|---|
| 26 events/s | 1 run, 20 files | 4.891 s | 13.028 s | 13.163 s | Yes |
| 79 events/s | 1 run, 61 files | 5.148 s | 15.111 s | 16.970 s | Yes |
| 130 events/s | 1 run, 99 files | 6.141 s | 13.052 s | 15.511 s | Yes |
| 260 events/s | 1 run, 200 files | 15.908 s | 18.346 s | 21.183 s | Yes |
| 320 events/s | 1 run, 245 files | 21.310 s | 26.874 s | 28.914 s | Yes |
| 440 events/s | 1 run, 334 files | 32.753 s | 52.971 s | 55.497 s | No |
| 500 events/s | 1 run, 379 files | 48.406 s | 73.478 s | 75.842 s | No |

The normal and triple-demand workloads met the freshness target. At approximately triple demand, all 61 files became visible within 16.970 seconds.

The highest passing workload was 320 requested events per second. Its slowest file became visible after 28.914 seconds, leaving 1.086 seconds before the target was exceeded.

At 440 requested events per second, 193 of 334 files exceeded the target. At 500 requested events per second, 325 of 379 files exceeded it.

### Throughput and outstanding work

| Requested events/s | Achieved events/s | End-to-end events/s | Outstanding records | Clearance time | Files over 30 s |
|---:|---:|---:|---:|---:|---:|
| 26 | 25.71 | 25.29 | 0 | 1.061 s | 0 |
| 79 | 77.59 | 74.70 | 312 | 2.414 s | 0 |
| 130 | 128.38 | 120.93 | 348 | 3.741 s | 0 |
| 260 | 259.19 | 198.22 | 3,894 | 18.557 s | 0 |
| 320 | 317.56 | 214.40 | 7,078 | 29.159 s | 0 |
| 440 | 437.64 | 229.59 | 14,125 | 54.801 s | 193 |
| 500 | 494.05 | 222.77 | 19,543 | 73.946 s | 325 |

Outstanding work increased substantially from 260 requested events per second.

At 320 requested events per second, the generator delivered 317.56 events per second while end-to-end processing averaged 214.40 events per second. The pipeline still met the freshness target during the short workload, but 7,078 source occurrences remained outstanding when delivery ended.

At 440 and 500 requested events per second, the pipeline fell behind sufficiently for the freshness requirement to fail.

The generator achieved 494.05 events per second against a request of 500. The experiment therefore demonstrated a processing freshness failure before establishing a generator ceiling.

### Source and scoreboard reconciliation

| Requested events/s | Generated rows | Committed rows | Unaccounted rows | Scoreboard differences |
|---:|---:|---:|---:|---:|
| 26 | 1,622 | 1,622 | 0 | 0 |
| 79 | 4,837 | 4,837 | 0 | 0 |
| 130 | 7,805 | 7,805 | 0 | 0 |
| 260 | 15,639 | 15,639 | 0 | 0 |
| 320 | 19,244 | 19,244 | 0 | 0 |
| 440 | 26,466 | 26,466 | 0 | 0 |
| 500 | 30,000 | 30,000 | 0 | 0 |

All seven workloads accounted for every generated source occurrence and preserved valid event uniqueness.

The published scoreboard matched independently aggregated accepted events after each workload completed.

The two highest workloads failed the freshness requirement while preserving the final source reconciliation and scoreboard counts.

### Additional resource-monitoring runs

I repeated the normal and triple-demand workloads using the revised runner with container resource monitoring enabled.

These measurements were collected separately from the seven-workload benchmark.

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
| Outstanding records at delivery end | 102 | 225 |
| Backlog clearance time | 4.002 s | 4.068 s |
| Final backlog | 0 | 0 |
| Median freshness | 12.530 s | 7.019 s |
| p95 freshness | 21.300 s | 18.345 s |
| Worst freshness | 24.298 s | 21.103 s |
| Freshness misses | 0 | 0 |
| Duplicate occurrences | 6 | 26 |
| Incoming conflicting occurrences | 4 | 12 |
| Quarantined occurrences | 7 | 22 |
| Final valid events | 1,601 | 4,764 |
| Scoreboard differences | 0 | 0 |
| Overall result | PASS | PASS |

Both additional workloads met the freshness target and cleared their outstanding records.

The database classifies each incoming source occurrence as new, duplicate, conflicting or quarantined. A previously accepted event can subsequently become disputed and be removed from eligible activity.

For normal demand, 1,605 initially new events became 1,601 final valid events. For triple demand, 4,777 initially new events became 4,764 final valid events.

The final eligible count therefore depends on the outcome of the complete workload, including later conflicts.

### CPU and memory consumption

| Resource measurement | Normal demand | Triple demand |
|---|---:|---:|
| Spark allocated CPUs | 2 | 2 |
| Spark allocated memory | 4,096 MiB | 4,096 MiB |
| Spark mean sampled CPU | 164.25% | 147.21% |
| Spark peak sampled CPU | 204.42% | 203.56% |
| Spark mean CPU allocation used | 82.13% | 73.61% |
| Spark peak sampled memory | 1,148.93 MiB | 1,337.34 MiB |
| Spark observed memory headroom | 2,947.07 MiB | 2,758.66 MiB |
| Spark resource samples | 23 | 23 |
| Observation period | 63.921 s | 66.351 s |
| PostgreSQL mean sampled CPU | 19.59% | 17.86% |
| PostgreSQL peak sampled CPU | 42.15% | 42.25% |
| PostgreSQL peak sampled memory | 77.27 MiB | 83.64 MiB |
| PostgreSQL resource samples | 23 | 23 |
| Resource sampling errors | 0 | 0 |

The normal workload used an average of 82.13% of the allocated Spark CPU capacity. Triple demand used 73.61%.

Peak sampled Spark memory increased by 188.41 MiB under triple demand. More than 2,700 MiB of the allocation remained available at the highest observed memory measurement in both runs.

CPU showed greater pressure than memory during these two workloads. The measurements do not establish the cause of the higher-rate freshness failures.

Both additional tests confirmed successful temporary resource cleanup and preservation of the original database counts and protected file metadata.

### Capacity assessment

The existing resource allocation met the freshness requirement at normal and approximately triple demand.

The documented short-duration freshness boundary lies between 320 and 440 requested events per second. The exact breaking point was not established.

I recommend reviewing processing capacity before accepting sustained workloads approaching 260 events per second. At that workload, 3,894 records remained outstanding when delivery ended, despite every measured file meeting the target.

The existing results support retaining the current allocation for the measured normal and triple-demand workloads.

## Before / after

The comparison below uses the original normal and triple-demand benchmark runs.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Requested events/s | 26 | 79 | +53 |
| Achieved generator events/s | 25.71 | 77.59 | +51.88 |
| End-to-end events/s | 25.29 | 74.70 | +49.41 |
| Median freshness | 4.891 s | 5.148 s | +0.257 s |
| p95 freshness | 13.028 s | 15.111 s | +2.083 s |
| Worst freshness | 13.163 s | 16.970 s | +3.807 s |
| Files exceeding 30 seconds | 0 | 0 | 0 |
| Unaccounted source occurrences | 0 | 0 | 0 |
| Scoreboard differences | 0 | 0 | 0 |

The additional resource-monitoring runs produced the following comparison.

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Generated rows | 1,622 | 4,837 | +3,215 |
| End-to-end events/s | 24.32 | 73.26 | +48.94 |
| Spark mean sampled CPU | 164.25% | 147.21% | -17.04 percentage points |
| Spark peak sampled memory | 1,148.93 MiB | 1,337.34 MiB | +188.41 MiB |
| Worst freshness | 24.298 s | 21.103 s | -3.195 s |
| Backlog clearance time | 4.002 s | 4.068 s | +0.066 s |

The additional triple-demand workload processed approximately three times the source occurrences within a similar total runtime and the same resource allocation.

The lower sampled average CPU and freshness figures at triple demand do not establish that increasing demand improves performance. Individual runs can differ because of file composition, batch timing and scheduling.

## Caveats

- The normal-demand reference was calculated from the original sample size and the configured three-second delivery interval. The original profiling sample was generated without normal pacing.
- Each benchmark workload ran once with approximately one minute of generation. These measurements establish short-duration behaviour. They do not establish indefinite sustainable capacity.
- The first processing micro-batch was included. The separate freshness report covers an already-running application.
- The additional resource-monitoring runs used a revised runner. Their measurements are reported separately from the original benchmark.
- Database polling introduces observation delay.
- File visibility was established through committed raw or quarantine records. Source and scoreboard reconciliation were checked after processing.
- The ten-file admission limit may constrain throughput. The experiments did not isolate its contribution from parsing, database writes or other processing costs.
- CPU and memory measurements are sampled observations. Peak CPU readings slightly exceeded the nominal two-core reporting percentage and have been retained as observed.
- PostgreSQL resource measurements cover the database container as a whole.
- The additional triple-demand run recorded thirteen fewer final valid events than cumulative new events and twelve incoming conflicting occurrences. The temporary database was removed after execution. The remaining one-record classification difference cannot be traced independently from the retained aggregate results.
- The results apply to the stated local hardware and processing configuration. No alternative processing engine was benchmarked.