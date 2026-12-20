# Freshness alert report

## Target

Notify operations when a completed shopper activity file remains outstanding for more than 30 seconds.

Send a recovery notification when no overdue files remain. A quiet feed with no outstanding deliveries must not generate an alert.

## Method

- **Hardware / container spec:** Spark 4.1.3 running locally with two CPUs, 4 GiB container memory and 2 GiB driver memory. PostgreSQL 16.16 stores processing results. Mailpit provides the operations inbox.
- **What was timed, from which event to which event:** I measured the age of the oldest outstanding file when the alert was issued and the elapsed time between the initial alert and confirmed recovery.
- **Runs, warm or cold, and which figure is reported:** One controlled interruption of an established streaming workload. The independent monitor continued running while ingestion was stopped. A completed file containing 116 source occurrences was introduced.
- **How to reproduce:** Start the monitoring process against an established checkpoint, confirm that all previous files have completed, introduce a new file while ingestion is stopped and restore processing using the existing checkpoint.

The monitor compares physical landing files with committed Spark file-source progress and PostgreSQL batch history.

The file modification timestamp represents the time a completed file was published. A file remains outstanding until committed processing progress covers its delivery.

This approach distinguishes delayed processing from an idle feed. It also recognises completed re-uploads that do not create additional stored shopper events.

### Monitoring configuration

| Setting | Value | Reason |
|---|---:|---|
| Freshness threshold | 30 seconds | Matches Nana's reporting requirement |
| Inspection interval | 5 seconds | Detects an overdue file promptly while limiting repeated inspections |
| Reminder interval | 300 seconds | Keeps an unresolved incident visible without sending a message every minute |
| Recovery notification | Once per resolved incident | Confirms that no overdue files remain |
| First responder | On-call data engineer | Responsible for restoring processing and checking the recovered figures |

### Reproduction instructions

Use a controlled environment with an established query checkpoint and no outstanding files.

Start the mail service.

```powershell
docker compose --profile alerts up -d --no-deps mailpit
```

Open the operations inbox at `http://localhost:8025` when using the default published port.

Check the existing delivery state.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/common/file_completion.py
```

Confirm that Spark and database batch progress agree and that no files remain outstanding.

Start the independent monitor in a separate terminal.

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

1. Stop the streaming application while leaving the database, Spark container and monitor running.
2. Leave the landing directory unchanged for more than 30 seconds and confirm that no alert is generated.
3. Publish a previously unused completed file through a temporary filename followed by an atomic rename.
4. Set its modification timestamp immediately before publication.
5. Allow the outstanding file to exceed 30 seconds.
6. Confirm that the operations inbox receives an alert identifying the delayed file, its age, the expected impact and the first response.

Inspect the outstanding delivery independently.

```powershell
docker compose exec -T spark python3 `
    /opt/kloudkart/jobs/05_monitor_freshness.py `
    --threshold 30 `
    --check-only
```

An overdue delivery returns exit code 1.

Restore the streaming application using its existing checkpoint.

```powershell
docker compose exec spark spark-submit `
    --master "local[2]" `
    /opt/kloudkart/jobs/04_stream_shopper_events.py `
    --max-files 10 `
    --trigger-seconds 3 `
    --late-minutes 30
```

Confirm that the delayed file completes, the recovery message carries the original incident identifier and the next independent freshness inspection returns exit code 0.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---:|---:|---|
| Outstanding file age at alert | 1 | 32.8 s | N/A | 32.8 s | Freshness breached as intended |
| Detection delay beyond threshold | 1 | 2.8 s | N/A | 2.8 s | Yes, within one inspection interval |
| Observed incident duration | 1 | 255.2 s | N/A | 255.2 s | Recovery notification delivered |

The monitor detected the overdue file 2.8 seconds after the freshness threshold was crossed.

The initial alert and recovery message reached the operations inbox under the same incident identifier.

The idle-feed check produced no unnecessary alert.

### Incident timeline

All times are UTC on 20 December 2026.

| Time | Observation |
|---|---|
| 06:58:21 | The monitor started with 107 completed files and no outstanding deliveries. |
| 07:01:43 | A new file containing 116 records landed while ingestion was stopped. |
| 07:01:46 | The monitor observed one outstanding file within the freshness target. |
| 07:02:16 | The oldest outstanding file reached 32.8 seconds of age and the alert was sent. |
| 07:06:10 | The streaming application began restarting with the existing checkpoint. |
| 07:06:32 | All 108 files were complete and the recovery notification was sent. |
| 07:06:37 | The next inspection confirmed normal operation. |

### Notification behaviour

| Condition | Configured response |
|---|---|
| No outstanding files | Remain healthy |
| Outstanding file within 30 seconds | Continue monitoring |
| First overdue file | Send an alert and establish an incident |
| Additional overdue files during an incident | Retain the existing incident |
| Incident unresolved after five minutes | Send a reminder |
| No overdue files remain | Send one recovery notification |
| Database or checkpoint inspection fails | Report a monitoring error and preserve the incident state |

The incident cleared before the five-minute reminder interval elapsed. Reminder delivery was therefore not exercised during this demonstration.

### First response

The on-call data engineer should:

1. Check whether the streaming application is running.
2. Inspect recent processing errors and outstanding files.
3. Confirm database availability and checkpoint alignment.
4. Restore processing using the existing checkpoint.
5. Confirm that overdue files have cleared.
6. Reconcile source records, accepted event identifiers and scoreboard totals before closing the incident.

The first response must preserve the existing checkpoint and source files. Re-uploading files or deleting the checkpoint could introduce unnecessary recovery work.

## Before / after

| Query / stage | Before | After | Change |
|---|---:|---:|---:|
| Completed files | 107 | 108 | +1 |
| Committed batches | 23 | 24 | +1 |
| Processed source occurrences | 8,387 | 8,503 | +116 |
| Valid events | 5,795 | 5,908 | +113 |
| Product views | 4,903 | 4,996 | +93 |
| Cart additions | 731 | 746 | +15 |
| Purchases | 161 | 166 | +5 |
| Streaming query generations | 1 | 1 | 0 |

The recovered batch contained 116 source occurrences. Of these, 113 were accepted and three entered quarantine. No additional duplicate or conflicting occurrences were recorded.

The increase in scoreboard activity reconciled with the accepted events.

93 views + 15 cart additions + 5 purchases = 113 additional accepted events.

All 8,503 cumulative source occurrences were accounted for. The final scoreboard contained 5,908 activities matching 5,908 distinct valid event identifiers.

## Caveats

- The interruption was deliberately introduced to demonstrate alert delivery and recovery.
- The incident duration includes the time spent waiting before processing was restored.
- One incident was observed. A percentile distribution cannot be established from this single demonstration.
- The five-minute reminder was configured but was not due before recovery.
- The monitor depends on the supplied file-source checkpoint format and retained landing files.
- File modification time must represent the publication time of a completed delivery.
- The incident state survives monitor process restarts while its state file remains available. Container recreation can remove the temporary state file.
- The demonstrated inbox is a local test destination. A production deployment would require a monitored operations mailbox or equivalent notification channel.