# Freshness alert report

## Target

Notify operations when a completed shopper activity file remains outstanding for more than 30 seconds.

Send a recovery notification when no overdue files remain. An idle feed must not generate a freshness alert.

## Method

- **Hardware / container spec:** Spark 4.1.3 with two CPUs, 4 GiB container memory and 2 GB driver memory. PostgreSQL 16.16 stores the processing results. Mailpit provides the operations inbox.
- **What was timed:** The age of the outstanding file at detection and the elapsed time between the initial alert and confirmed recovery.
- **Runs:** One controlled interruption using the existing streaming checkpoint. The monitor continued running while ingestion was stopped. One additional file containing 116 records was delivered.
- **Configuration:** A 30-second freshness threshold, a five-second checking interval and a 300-second reminder interval.
- **How to reproduce:** Start the monitoring process against an established streaming checkpoint, introduce a completed file while ingestion is stopped and restore processing using the same checkpoint.

The monitor compares completed landing files with Spark's committed file-source progress and PostgreSQL's committed batch history. The file modification timestamp represents arrival when a completed file is published.

This distinguishes an overdue delivery from a quiet period with no incoming activity. It also recognises successfully processed replay files that create no additional business records.

### Start the mail service

```powershell
docker compose --profile alerts up -d --no-deps mailpit
```

Open the operations inbox at `http://localhost:8025` when using the default port.

### Check the existing delivery state

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Confirm that the checkpoint and database agree before starting the demonstration.

### Start the independent monitor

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

Leave the monitor running independently of the ingestion application.

### Demonstrate a breach

Use a controlled environment with an established checkpoint and no outstanding files.

1. Stop the ingestion application while leaving the monitor running.
2. Confirm that an idle feed produces no alert.
3. Deliver one previously unused generator file through a temporary filename followed by an atomic rename.
4. Set its modification timestamp immediately before publication.
5. Allow the outstanding file to exceed 30 seconds.
6. Confirm that the operations inbox receives an alert identifying the delayed file, its age and the first response.

Check the breach independently.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

An active freshness breach returns exit code 1.

### Restore processing

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Confirm that the application resumes from the existing checkpoint and that the recovery notification carries the original incident identifier.

Repeat the independent freshness inspection. A healthy result returns exit code 0.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Outstanding file age at detection | 1 | 32.8 s | 32.8 s | 32.8 s | Alert fired |
| Detection delay beyond threshold | 1 | 2.8 s | 2.8 s | 2.8 s | Within checking interval |
| Observed incident duration | 1 | 255.2 s | 255.2 s | 255.2 s | Recovery sent |

The controlled interruption exceeded the freshness requirement as intended. Operations received an alert 2.8 seconds after the threshold was crossed.

The alert and recovery notifications shared the same incident identifier. No reminder was due before recovery.

### Incident timeline

All times are UTC on 20 December 2026.

| Time | Observation |
|---|---|
| 06:58:21 | Monitor started with 107 completed files and no outstanding deliveries. |
| 07:01:43 | A new file containing 116 records landed while ingestion was stopped. |
| 07:01:46 | The monitor observed one outstanding file within the freshness target. |
| 07:02:16 | The file reached 32.8 seconds of age and the alert was sent. |
| 07:06:10 | The streaming application began restarting with its existing checkpoint. |
| 07:06:32 | All 108 files were complete and the recovery notification was sent. |
| 07:06:37 | The next inspection confirmed normal operation. |

### Notification behaviour

| Condition | Response |
|---|---|
| No outstanding files | Remain healthy |
| Outstanding file within 30 seconds | Continue monitoring |
| First overdue file | Send an alert |
| Additional overdue files during an incident | Maintain the same incident |
| Incident unresolved for five minutes | Send a reminder |
| No overdue files remain | Send one recovery notification |
| Database or checkpoint unavailable | Report a monitoring error and retain the incident state |

### First response

1. Check whether the streaming application is running.
2. Inspect outstanding files and recent processing errors.
3. Confirm database availability and checkpoint alignment.
4. Restore processing using the existing checkpoint.
5. Confirm that overdue files have cleared and reconcile the scoreboard before closing the incident.

Do not delete the checkpoint or re-upload files as an initial recovery action.

## Before / after

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Completed files | 107 | 108 | +1 |
| Committed batches | 23 | 24 | +1 |
| Source occurrences | 8,387 | 8,503 | +116 |
| Valid events | 5,795 | 5,908 | +113 |
| Product views | 4,903 | 4,996 | +93 |
| Cart additions | 731 | 746 | +15 |
| Purchases | 161 | 166 | +5 |
| Streaming query generations | 1 | 1 | 0 |

The recovered batch contained 116 source records. Of these, 113 were accepted and three were quarantined. No duplicates or conflicts were introduced.

All 8,503 source occurrences reconciled. The scoreboard contained 5,908 activities matching 5,908 unique valid event identifiers.

## Caveats

- The incident was deliberately induced to verify alert delivery and recovery.
- The 255.2-second incident duration includes the wait before processing was restored.
- The five-second inspection interval introduces a small detection delay.
- The demonstration ended before the five-minute reminder interval elapsed.
- The monitor depends on the current file-source checkpoint format and retained landing files.
- The incident state survives monitor process restarts within the running container. Container recreation requires persistent incident-state storage to preserve unresolved notification history.
- The monitor treats file modification time as the arrival timestamp. Incoming files must preserve the publication-time convention.