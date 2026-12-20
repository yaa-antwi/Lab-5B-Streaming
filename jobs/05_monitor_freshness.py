#!/usr/bin/env python3
"""Monitor landed-to-queryable shopper event freshness.

The monitor runs independently of the streaming application.

It compares physical file arrivals with committed Spark and
PostgreSQL progress, sends an alert for overdue deliveries and
sends a recovery notification when the overdue backlog clears.
"""

import argparse
import json
import math
import os
import smtplib
import sys
import time
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path
from uuid import uuid4

import psycopg


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))

from common.file_completion import inspect_delivery


def positive_number(value: str) -> float:
    """Accept only finite, positive timing settings."""

    number = float(value)

    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError(
            "Value must be a positive finite number"
        )

    return number


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Monitor shopper event freshness."
    )

    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=os.environ.get("LANDING_DIR"),
        help="Directory containing incoming event files.",
    )

    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=os.environ.get("CHECKPOINT_DIR"),
        help="Root directory containing streaming checkpoints.",
    )

    parser.add_argument(
        "--query-name",
        default="shopper_events",
        help="Streaming checkpoint directory name.",
    )

    parser.add_argument(
        "--file-pattern",
        default="events_*.csv",
        help="Completed source file pattern.",
    )

    parser.add_argument(
        "--threshold",
        type=positive_number,
        default=30,
        help="Maximum permitted freshness delay in seconds.",
    )

    parser.add_argument(
        "--check-interval",
        type=positive_number,
        default=5,
        help="Seconds between monitoring checks.",
    )

    parser.add_argument(
        "--repeat-interval",
        type=positive_number,
        default=300,
        help="Seconds between unresolved incident reminders.",
    )

    parser.add_argument(
        "--smtp-host",
        default=os.environ.get("SMTP_HOST"),
        help="SMTP service hostname.",
    )

    parser.add_argument(
        "--smtp-port",
        type=int,
        default=os.environ.get("SMTP_PORT"),
        help="SMTP service port.",
    )

    parser.add_argument(
        "--smtp-timeout",
        type=positive_number,
        default=5,
        help="SMTP connection timeout in seconds.",
    )

    parser.add_argument(
        "--sender",
        default=os.environ.get("ALERT_FROM"),
        help="Sender email address.",
    )

    parser.add_argument(
        "--recipient",
        default=os.environ.get("ALERT_TO"),
        help="Operations recipient email address.",
    )

    parser.add_argument(
        "--state-file",
        type=Path,
        help="Independent file for unresolved incident state.",
    )

    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Inspect freshness once without sending email or writing state.",
    )

    args = parser.parse_args()

    if args.landing_dir is None:
        parser.error("A landing directory is required")

    if args.checkpoint_dir is None:
        parser.error("A checkpoint directory is required")

    if args.check_interval > args.threshold:
        parser.error(
            "The check interval must not exceed the threshold"
        )

    if args.repeat_interval < args.check_interval:
        parser.error(
            "The reminder interval must be at least the check interval"
        )

    if not args.check_only:

        if not args.smtp_host:
            parser.error("An SMTP hostname is required")

        if args.smtp_port is None or not 1 <= args.smtp_port <= 65535:
            parser.error("A valid SMTP port is required")

        if not args.sender or not args.recipient:
            parser.error(
                "Sender and recipient addresses are required"
            )

        if args.state_file is None:
            parser.error(
                "An incident state file is required"
            )

    return args


def utc_timestamp(value: float) -> str:
    """Format notification timestamps consistently in UTC."""

    return datetime.fromtimestamp(
        value,
        timezone.utc,
    ).isoformat(timespec="seconds")


def validate_paths(args):
    """Keep monitoring state outside business data and checkpoints."""

    landing = args.landing_dir.resolve(strict=True)

    checkpoint_root = args.checkpoint_dir.resolve(
        strict=True
    )

    checkpoint = (
        checkpoint_root / args.query_name
    ).resolve(strict=True)

    if not landing.is_dir():
        raise NotADirectoryError(landing)

    if not checkpoint.is_dir():
        raise NotADirectoryError(checkpoint)

    if checkpoint_root not in checkpoint.parents:
        raise ValueError(
            "The query must use an existing checkpoint directory"
        )

    if args.state_file is not None:

        state_file = args.state_file.resolve()

        if state_file.suffix != ".json":
            raise ValueError(
                "The monitoring state file must use .json"
            )

        if (
            landing in state_file.parents
            or checkpoint_root in state_file.parents
        ):
            raise ValueError(
                "Monitoring state must be outside landing "
                "and checkpoint directories"
            )

        if not state_file.parent.is_dir():
            raise FileNotFoundError(
                f"State directory does not exist: "
                f"{state_file.parent}"
            )

        if not os.access(state_file.parent, os.W_OK):
            raise PermissionError(
                "Monitoring state directory is not writable"
            )

        args.state_file = state_file

    return landing, checkpoint


def load_state(path: Path):
    """Restore an unresolved incident after a monitor restart."""

    if not path.exists():
        return None

    state = json.loads(
        path.read_text(encoding="utf-8")
    )

    required = {
        "incident_id",
        "query_id",
        "detected_at",
        "last_notification",
    }

    if not isinstance(state, dict):
        raise ValueError("Invalid incident state")

    if not required.issubset(state):
        raise ValueError(
            "Incident state is missing required fields"
        )

    for field in ("detected_at", "last_notification"):
        value = state[field]

        if not isinstance(value, (int, float)):
            raise ValueError("Invalid incident timestamp")

        if not math.isfinite(value) or value < 0:
            raise ValueError("Invalid incident timestamp")

    return state


def save_state(path: Path, state: dict):
    """Replace incident state atomically."""

    temporary = path.with_name(
        f".{path.name}.{uuid4().hex}.tmp"
    )

    try:
        temporary.write_text(
            json.dumps(
                state,
                indent=2,
                sort_keys=True,
            ),
            encoding="utf-8",
        )

        temporary.replace(path)

    finally:
        temporary.unlink(missing_ok=True)


def read_delivery(landing, checkpoint, pattern):
    """Read the current committed file progress independently."""

    with psycopg.connect(
        connect_timeout=5,
        autocommit=True,
        application_name="freshness_monitor",
    ) as connection:

        connection.execute(
            "SET default_transaction_read_only = on"
        )

        connection.execute(
            "SET statement_timeout = '10s'"
        )

        return inspect_delivery(
            connection=connection,
            landing=landing,
            checkpoint=checkpoint,
            pattern=pattern,
        )


def overdue_files(pending, now, threshold):
    """Identify outstanding files that exceed the freshness target."""

    overdue = {}

    for name, modified_ms in pending.items():

        age = now - modified_ms / 1000

        if age < -1:
            raise ValueError(
                f"Future file modification time detected: {name}"
            )

        if age > threshold:
            overdue[name] = age

    return overdue


def send_email(args, subject, body):
    """Deliver one operational notification through SMTP."""

    message = EmailMessage()

    message["From"] = args.sender
    message["To"] = args.recipient
    message["Subject"] = subject

    message.set_content(body)

    with smtplib.SMTP(
        args.smtp_host,
        args.smtp_port,
        timeout=args.smtp_timeout,
    ) as smtp:

        refused = smtp.send_message(message)

        if refused:
            raise RuntimeError(
                "SMTP refused the notification recipient"
            )


def alert_message(
    args,
    snapshot,
    overdue,
    incident_id,
    detected_at,
    now,
    reminder,
):
    """Prepare an initial alert or an unresolved incident reminder."""

    oldest_file = max(
        overdue,
        key=overdue.get,
    )

    oldest_age = overdue[oldest_file]

    notification = (
        "REMINDER"
        if reminder
        else "ALERT"
    )

    subject = (
        f"Kloud Kart | {notification} | "
        "Shopper activity is delayed"
    )

    body = (
        "Shopper activity has exceeded the freshness target.\n\n"
        f"Incident: {incident_id}\n"
        f"Detected at: {utc_timestamp(detected_at)}\n"
        f"Checked at: {utc_timestamp(now)}\n"
        f"Freshness target: {args.threshold:g} seconds\n"
        f"Oldest outstanding file: {oldest_file}\n"
        f"Oldest file age: {oldest_age:.1f} seconds\n"
        f"Outstanding files: {len(snapshot['pending'])}\n"
        f"Overdue files: {len(overdue)}\n"
        f"Latest committed batch: {snapshot['spark_batch']}\n\n"
        "Impact\n\n"
        "The live scoreboard may understate current "
        "shopper activity.\n\n"
        "First response\n\n"
        "Check whether the streaming application is running. "
        "Review recent processing errors and outstanding files. "
        "Restore processing with the existing checkpoint.\n\n"
        "Do not delete the checkpoint or re-upload files "
        "as the first response."
    )

    return subject, body


def recovery_message(args, state, snapshot, now):
    """Prepare a recovery message for the existing incident."""

    duration = max(
        0,
        now - state["detected_at"],
    )

    subject = (
        "Kloud Kart | RECOVERED | "
        "Shopper activity is within target"
    )

    body = (
        "The shopper activity freshness incident has cleared.\n\n"
        f"Incident: {state['incident_id']}\n"
        f"Detected at: "
        f"{utc_timestamp(state['detected_at'])}\n"
        f"Recovered at: {utc_timestamp(now)}\n"
        f"Observed incident duration: {duration:.1f} seconds\n"
        f"Freshness target: {args.threshold:g} seconds\n"
        "Overdue files: 0\n"
        f"Outstanding files: {len(snapshot['pending'])}\n"
        f"Latest committed batch: {snapshot['spark_batch']}\n\n"
        "No outstanding file exceeds the freshness target. "
        "Confirm the latest scoreboard and batch reconciliation "
        "before closing the incident."
    )

    return subject, body


def evaluate(args, snapshot, now, state):
    """Apply the alert, reminder and recovery rules."""

    if (
        state is not None
        and state["query_id"] != snapshot["query_id"]
    ):
        raise RuntimeError(
            "Streaming query identity changed during an incident"
        )

    if snapshot["spark_batch"] != snapshot["database_batch"]:
        raise RuntimeError(
            "Waiting for Spark and database progress to align"
        )

    pending = snapshot["pending"]

    overdue = overdue_files(
        pending,
        now,
        args.threshold,
    )

    if overdue:

        if state is not None:

            since_notification = (
                now - state["last_notification"]
            )

            if since_notification < args.repeat_interval:
                return state, "ALERT_ACTIVE"

        reminder = state is not None

        incident_id = (
            state["incident_id"]
            if reminder
            else uuid4().hex
        )

        detected_at = (
            state["detected_at"]
            if reminder
            else now
        )

        subject, body = alert_message(
            args=args,
            snapshot=snapshot,
            overdue=overdue,
            incident_id=incident_id,
            detected_at=detected_at,
            now=now,
            reminder=reminder,
        )

        send_email(
            args,
            subject,
            body,
        )

        new_state = {
            "incident_id": incident_id,
            "query_id": snapshot["query_id"],
            "detected_at": detected_at,
            "last_notification": now,
        }

        save_state(
            args.state_file,
            new_state,
        )

        notification = (
            "REMINDER_SENT"
            if reminder
            else "ALERT_SENT"
        )

        print(
            f"{notification} "
            f"INCIDENT={incident_id} "
            f"OVERDUE={len(overdue)} "
            f"OLDEST_SECONDS={max(overdue.values()):.1f} "
            f"UTC={utc_timestamp(now)}",
            flush=True,
        )

        return new_state, "ALERT_ACTIVE"

    if state is not None:

        subject, body = recovery_message(
            args,
            state,
            snapshot,
            now,
        )

        send_email(
            args,
            subject,
            body,
        )

        args.state_file.unlink(missing_ok=True)

        print(
            f"RECOVERY_SENT "
            f"INCIDENT={state['incident_id']} "
            f"DURATION_SECONDS="
            f"{now - state['detected_at']:.1f} "
            f"UTC={utc_timestamp(now)}",
            flush=True,
        )

        return None, "RECOVERED"

    if pending:
        return None, "WITHIN_TARGET"

    return None, "CURRENT"


def check_once(args, landing, checkpoint):
    """Inspect delivery freshness without sending notifications."""

    snapshot = read_delivery(
        landing,
        checkpoint,
        args.file_pattern,
    )

    now = time.time()

    overdue = overdue_files(
        snapshot["pending"],
        now,
        args.threshold,
    )

    print("FRESHNESS INSPECTION")
    print("Query ID:", snapshot["query_id"])
    print("Spark batch:", snapshot["spark_batch"])
    print("Database batch:", snapshot["database_batch"])
    print("Physical files:", snapshot["landed"])
    print("Completed files:", snapshot["completed"])
    print("Outstanding files:", len(snapshot["pending"]))
    print("Overdue files:", len(overdue))
    print("Threshold seconds:", args.threshold)

    for name, age in sorted(overdue.items()):
        print(
            f"OVERDUE_FILE={name} "
            f"AGE_SECONDS={age:.1f}"
        )

    if snapshot["spark_batch"] != snapshot["database_batch"]:
        print("FRESHNESS_CHECK=INDETERMINATE")
        return 2

    if overdue:
        print("FRESHNESS_CHECK=BREACH")
        return 1

    print("FRESHNESS_CHECK=PASS")

    return 0


def monitor(args, landing, checkpoint):
    """Continue monitoring until stopped by the operator."""

    state = load_state(args.state_file)

    previous_status = None

    print("FRESHNESS_MONITOR_STARTED")
    print(f"THRESHOLD_SECONDS={args.threshold:g}")
    print(f"CHECK_INTERVAL_SECONDS={args.check_interval:g}")
    print(f"REPEAT_INTERVAL_SECONDS={args.repeat_interval:g}")
    print(f"SMTP_HOST={args.smtp_host}")
    print(f"SMTP_PORT={args.smtp_port}")

    if state is not None:
        print(
            f"INCIDENT_RESTORED={state['incident_id']}",
            flush=True,
        )

    try:
        while True:

            started = time.monotonic()

            try:
                snapshot = read_delivery(
                    landing,
                    checkpoint,
                    args.file_pattern,
                )

                now = time.time()

                state, status = evaluate(
                    args,
                    snapshot,
                    now,
                    state,
                )

                if status != previous_status:

                    print(
                        f"STATUS={status} "
                        f"LANDED={snapshot['landed']} "
                        f"COMPLETED={snapshot['completed']} "
                        f"PENDING={len(snapshot['pending'])} "
                        f"UTC={utc_timestamp(now)}",
                        flush=True,
                    )

                    previous_status = status

            except (
                psycopg.Error,
                OSError,
                smtplib.SMTPException,
                ValueError,
                KeyError,
                RuntimeError,
            ) as error:

                if previous_status != "MONITOR_ERROR":

                    print(
                        f"STATUS=MONITOR_ERROR "
                        f"UTC={utc_timestamp(time.time())} "
                        f"ERROR={error}",
                        file=sys.stderr,
                        flush=True,
                    )

                previous_status = "MONITOR_ERROR"

            elapsed = time.monotonic() - started

            time.sleep(
                max(
                    0,
                    args.check_interval - elapsed,
                )
            )

    except KeyboardInterrupt:
        print(
            "FRESHNESS_MONITOR_STOPPED",
            flush=True,
        )

    return 0


def main():
    args = parse_arguments()

    landing, checkpoint = validate_paths(args)

    if args.check_only:
        return check_once(
            args,
            landing,
            checkpoint,
        )

    return monitor(
        args,
        landing,
        checkpoint,
    )


if __name__ == "__main__":
    raise SystemExit(main())