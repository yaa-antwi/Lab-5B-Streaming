#!/usr/bin/env python3
"""Measure landed-to-queryable freshness for shopper event files.

Publish completed files at a configured interval and independently
verify their visibility in PostgreSQL.

The observer uses read-only database transactions.
"""

import argparse
import csv
import math
import os
import shutil
import time
from pathlib import Path
from statistics import median

import psycopg


BATCH_STATE_SQL = """
    SELECT
        count(DISTINCT query_id),
        min(query_id::text),
        sum(source_rows),
        sum(
            new_events
            + duplicate_rows
            + conflicting_rows
            + quarantined_rows
        )
    FROM streaming.processed_batches
"""


VISIBLE_FILES_SQL = """
    WITH expected AS (
        SELECT
            date_trunc(
                'minute',
                event_ts,
                'UTC'
            ) AS minute_start,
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
        GROUP BY 1, 2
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
    SELECT DISTINCT r.source_file
    FROM streaming.raw_events AS r
    JOIN streaming.valid_events AS v
      ON v.event_id = r.event_id
    WHERE r.source_file = ANY(%s::text[])
      AND r.event_status = 'accepted'
      AND NOT EXISTS (
          SELECT 1 FROM differences
      )
"""


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Measure streaming freshness."
    )

    parser.add_argument(
        "--source",
        type=Path,
        required=True,
        help="Directory containing generated continuation files.",
    )

    parser.add_argument(
        "--skip",
        type=int,
        required=True,
        help="Number of original generator batches already used.",
    )

    parser.add_argument(
        "--files",
        type=int,
        required=True,
        help="Number of additional files to deliver.",
    )

    parser.add_argument(
        "--baseline",
        type=int,
        required=True,
        help="Expected source count before measurement.",
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=3,
        help="Seconds between file arrivals.",
    )

    parser.add_argument(
        "--poll",
        type=float,
        default=0.5,
        help="Seconds between database observations.",
    )

    parser.add_argument(
        "--target",
        type=float,
        default=30,
        help="Maximum permitted freshness in seconds.",
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=120,
        help="Maximum observation time for each file.",
    )

    args = parser.parse_args()

    if args.skip < 0:
        parser.error("--skip cannot be negative")

    if args.files <= 0:
        parser.error("--files must be positive")

    if args.baseline < 0:
        parser.error("--baseline cannot be negative")

    settings = (
        args.interval,
        args.poll,
        args.target,
        args.timeout,
    )

    if not all(
        math.isfinite(value) and value > 0
        for value in settings
    ):
        parser.error("Timing settings must be positive and finite")

    if args.timeout <= args.target:
        parser.error("--timeout must exceed --target")

    return args


def count_rows(path: Path) -> int:
    """Count source occurrences without assuming a header exists."""

    with path.open(
        encoding="utf-8-sig",
        newline="",
    ) as stream:
        reader = csv.reader(stream)

        first = next(reader, None)

        if first is None:
            return 0

        first_is_header = (
            bool(first)
            and first[0] == "event_id"
        )

        return (
            int(not first_is_header)
            + sum(1 for _ in reader)
        )


def database_state(connection):
    """Check the query generation and source reconciliation."""

    result = connection.execute(
        BATCH_STATE_SQL
    ).fetchone()

    generations, query_id, rows, accounted = result

    if generations != 1:
        raise RuntimeError(
            "Expected exactly one streaming query generation"
        )

    if rows is None or rows != accounted:
        raise RuntimeError(
            "Existing batch reconciliation failed"
        )

    return query_id, int(rows)


def prepare_delivery(args, landing: Path):
    """Validate the continuation before delivering any files."""

    if not args.source.is_dir():
        raise FileNotFoundError(
            f"Source directory does not exist: {args.source}"
        )

    if not landing.is_dir():
        raise FileNotFoundError(
            f"Landing directory does not exist: {landing}"
        )

    if args.source.resolve() == landing.resolve():
        raise ValueError(
            "Source and landing directories must be separate"
        )

    generated = sorted(
        args.source.glob("events_*.csv")
    )

    existing = sorted(
        landing.glob("events_*.csv")
    )

    if not existing:
        raise RuntimeError(
            "The existing landing directory is empty"
        )

    if len(generated) != args.skip + args.files:
        raise RuntimeError(
            "Unexpected number of generated source files"
        )

    last_sequence = max(
        int(path.name.split("_")[1])
        for path in existing
    )

    plan = []

    for position, source in enumerate(
        generated[args.skip:],
        start=1,
    ):
        rows = count_rows(source)

        if rows == 0:
            raise RuntimeError(
                f"Empty source file: {source.name}"
            )

        suffix = source.name.split("_", 2)[2]

        destination = landing / (
            f"events_{last_sequence + position:06d}_{suffix}"
        )

        temporary = landing / (
            f".{destination.name}.partial"
        )

        if destination.exists() or temporary.exists():
            raise FileExistsError(
                f"Destination already exists: {destination.name}"
            )

        plan.append(
            (source, temporary, destination, rows)
        )

    return plan


def publish_file(
    source: Path,
    temporary: Path,
    destination: Path,
) -> float:
    """Expose a completed CSV through a same-directory rename."""

    with source.open("rb") as input_file:
        with temporary.open("xb") as output_file:
            shutil.copyfileobj(
                input_file,
                output_file,
            )

    if temporary.stat().st_size != source.stat().st_size:
        raise RuntimeError(
            f"Incomplete file transfer: {source.name}"
        )

    if destination.exists():
        raise FileExistsError(
            f"Refusing to replace {destination.name}"
        )

    landed = time.monotonic()

    temporary.rename(destination)

    return landed


def visible_files(connection, names):
    """Return files whose accepted events and scoreboard are visible."""

    with connection.cursor() as cursor:
        cursor.execute(
            VISIBLE_FILES_SQL,
            (list(names),),
        )

        return {
            row[0]
            for row in cursor
        }


def report_results(timings, target):
    """Report the distribution of observed freshness values."""

    ordered = sorted(timings.values())

    if not ordered:
        raise RuntimeError(
            "No freshness observations were recorded"
        )

    p95_position = math.ceil(
        0.95 * len(ordered)
    ) - 1

    p95 = ordered[p95_position]

    misses = sum(
        elapsed > target
        for elapsed in ordered
    )

    print("\nFRESHNESS RESULTS")
    print(f"FILES_MEASURED={len(ordered)}")
    print(f"TARGET_SECONDS={target:.3f}")
    print(f"MEDIAN_SECONDS={median(ordered):.3f}")
    print(f"P95_SECONDS={p95:.3f}")
    print(f"WORST_SECONDS={max(ordered):.3f}")
    print(f"TARGET_MISSES={misses}")

    print(
        "TARGET_MET=YES"
        if misses == 0
        else "TARGET_MET=NO"
    )

    return misses == 0


def measure(args, connection):
    """Deliver files and observe the running pipeline independently."""

    landing = Path(os.environ["LANDING_DIR"])

    query_id, baseline = database_state(connection)

    if baseline != args.baseline:
        raise RuntimeError(
            f"Expected {args.baseline} source records, "
            f"found {baseline}"
        )

    plan = prepare_delivery(args, landing)

    source_rows = sum(
        item[3] for item in plan
    )

    print("MEASUREMENT SETTINGS")
    print(f"QUERY_ID={query_id}")
    print(f"BASELINE_SOURCE_ROWS={baseline}")
    print(f"FILES_TO_DELIVER={len(plan)}")
    print(f"ADDITIONAL_SOURCE_ROWS={source_rows}")
    print(f"DELIVERY_INTERVAL_SECONDS={args.interval}")
    print(f"POLL_INTERVAL_SECONDS={args.poll}")
    print(f"TARGET_SECONDS={args.target}")

    pending = {}
    timings = {}

    index = 0

    next_delivery = time.monotonic()
    next_poll = next_delivery

    while index < len(plan) or pending:

        if (
            index < len(plan)
            and time.monotonic() >= next_delivery
        ):
            source, temporary, destination, rows = (
                plan[index]
            )

            landed = publish_file(
                source,
                temporary,
                destination,
            )

            pending[destination.name] = landed

            print(
                f"LANDED={destination.name} "
                f"ROWS={rows}",
                flush=True,
            )

            next_delivery = landed + args.interval

            index += 1

        if pending and time.monotonic() >= next_poll:

            visible = visible_files(
                connection,
                pending.keys(),
            )

            observed = time.monotonic()

            for name in sorted(visible):

                elapsed = observed - pending.pop(name)

                timings[name] = elapsed

                status = (
                    "PASS"
                    if elapsed <= args.target
                    else "FAIL"
                )

                print(
                    f"QUERYABLE={name} "
                    f"SECONDS={elapsed:.3f} "
                    f"STATUS={status}",
                    flush=True,
                )

            for name, landed in pending.items():

                if observed - landed >= args.timeout:
                    print(
                        f"TIMEOUT={name} "
                        f"SECONDS={observed - landed:.3f}",
                        flush=True,
                    )

                    print("TARGET_MET=NO", flush=True)

                    raise TimeoutError(
                        "An incoming file did not become "
                        "queryable within the observation period"
                    )

            next_poll = observed + args.poll

        deadlines = []

        if index < len(plan):
            deadlines.append(next_delivery)

        if pending:
            deadlines.append(next_poll)

        if deadlines:
            time.sleep(
                max(
                    0,
                    min(deadlines) - time.monotonic(),
                )
            )

    final_query_id, final_rows = database_state(
        connection
    )

    if final_query_id != query_id:
        raise RuntimeError(
            "Streaming query identity changed during measurement"
        )

    if final_rows != baseline + source_rows:
        raise RuntimeError(
            "Final source reconciliation failed. "
            f"Expected {baseline + source_rows}, "
            f"received {final_rows}"
        )

    if len(timings) != len(plan):
        raise RuntimeError(
            "Missing per-file freshness measurements"
        )

    print("\nFINAL RECONCILIATION")
    print(f"FINAL_SOURCE_ROWS={final_rows}")
    print(f"ADDITIONAL_ROWS={final_rows - baseline}")
    print("QUERY_CONTINUITY=PASS")
    print("SOURCE_RECONCILIATION=PASS")
    print("SCOREBOARD_RECONCILIATION=PASS")

    return report_results(
        timings,
        args.target,
    )


def main():
    args = parse_arguments()

    with psycopg.connect(
        connect_timeout=5,
        autocommit=True,
        application_name="freshness_measurement",
    ) as connection:

        connection.execute(
            "SET default_transaction_read_only = on"
        )

        connection.execute(
            "SET statement_timeout = '10s'"
        )

        passed = measure(
            args,
            connection,
        )

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())