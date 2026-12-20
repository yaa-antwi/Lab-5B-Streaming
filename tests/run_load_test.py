#!/usr/bin/env python3
"""Run an isolated workload against the existing streaming application.

Run from the project root on the host machine.

Each workload receives a new database, landing directory, checkpoint
directory and Spark container. The existing streaming database and
checkpoint are preserved.
"""

import argparse
import csv
import json
import math
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from resource_monitor import ResourceMonitor


ROOT = Path(__file__).resolve().parents[1]

GENERATOR = ROOT / "event_generator.py"
SQL_DIR = ROOT / "sql"

SCHEMA_SQL = SQL_DIR / "01_streaming_schema.sql"
BATCH_SQL = SQL_DIR / "02_apply_batch.sql"

JOB = "/opt/kloudkart/jobs/04_stream_shopper_events.py"

TEST_PREFIX = "kk5b_load_"


def run_command(
    command,
    *,
    input_text=None,
    env=None,
    timeout=60,
):
    """Execute a command without invoking a shell on the host."""

    result = subprocess.run(
        command,
        cwd=ROOT,
        env=env,
        input=input_text,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=timeout,
    )

    if result.returncode != 0:
        raise RuntimeError(
            result.stderr.strip()
            or result.stdout.strip()
            or f"Command failed: {command[0]}"
        )

    return result.stdout.strip()


def compose(*arguments, **kwargs):
    return run_command(
        ["docker", "compose", *arguments],
        **kwargs,
    )


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Run an isolated streaming load test."
    )

    parser.add_argument(
        "--cohort",
        required=True,
    )

    parser.add_argument(
        "--rate",
        type=int,
        required=True,
        help="Requested source records per second.",
    )

    parser.add_argument(
        "--seconds",
        type=int,
        default=60,
        help="Generator workload duration.",
    )

    parser.add_argument(
        "--max-files",
        type=int,
        default=10,
        help="Maximum files per Spark trigger.",
    )

    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=3,
    )

    parser.add_argument(
        "--late-minutes",
        type=int,
        default=30,
    )

    parser.add_argument(
        "--target",
        type=float,
        default=30,
    )

    parser.add_argument(
        "--poll",
        type=float,
        default=1,
    )

    parser.add_argument(
        "--drain-timeout",
        type=int,
        default=180,
    )

    parser.add_argument(
        "--startup-timeout",
        type=int,
        default=120,
    )

    parser.add_argument(
        "--keep",
        action="store_true",
        help="Retain the isolated database and files for investigation.",
    )

    args = parser.parse_args()

    settings = (
        args.rate,
        args.seconds,
        args.max_files,
        args.trigger_seconds,
        args.late_minutes,
        args.target,
        args.poll,
        args.drain_timeout,
        args.startup_timeout,
    )

    if not all(
        math.isfinite(value) and value > 0
        for value in settings
    ):
        parser.error("All numeric settings must be positive")

    return args


def database_command(database, statement):
    """Execute SQL through the existing database administrator."""

    return compose(
        "exec",
        "-T",
        "db",
        "sh",
        "-c",
        'exec psql -X -qAt -v ON_ERROR_STOP=1 '
        '-U "$POSTGRES_USER" -d "$1"',
        "psql",
        database,
        input_text=statement,
        timeout=120,
    )


def admin_database():
    return compose(
        "exec",
        "-T",
        "db",
        "printenv",
        "POSTGRES_DB",
    )


def read_json(database, statement):
    """Read one aggregate result in a read-only transaction."""

    output = database_command(
        database,
        f"""
        BEGIN READ ONLY;

        SELECT row_to_json(result)
        FROM (
            {statement}
        ) AS result;

        COMMIT;
        """,
    )

    return json.loads(output)


def validate_database_name(database, original):
    suffix = database.removeprefix(TEST_PREFIX)

    if (
        database == original
        or not database.startswith(TEST_PREFIX)
        or len(suffix) != 32
        or any(
            character not in "0123456789abcdef"
            for character in suffix
        )
    ):
        raise RuntimeError(
            "Unsafe temporary database name"
        )


def baseline(database):
    """Capture the protected database state."""

    return read_json(
        database,
        """
        SELECT
            (SELECT count(*)
             FROM streaming.raw_events) AS raw_events,

            (SELECT count(*)
             FROM streaming.quarantine) AS quarantine,

            (SELECT count(*)
             FROM streaming.valid_events) AS valid_events,

            (SELECT count(*)
             FROM streaming.processed_batches) AS batches,

            (SELECT coalesce(sum(source_rows), 0)
             FROM streaming.processed_batches) AS source_rows,

            (SELECT max(batch_id)
             FROM streaming.processed_batches) AS last_batch,

            (SELECT count(*)
             FROM streaming.live_scoreboard) AS groups,

            (SELECT coalesce(sum(views), 0)
             FROM streaming.live_scoreboard) AS views,

            (SELECT coalesce(sum(cart_adds), 0)
             FROM streaming.live_scoreboard) AS cart_adds,

            (SELECT coalesce(sum(purchases), 0)
             FROM streaming.live_scoreboard) AS purchases
        """,
    )


def original_paths():
    """Read existing bind-mounted paths from the Spark service."""

    container = compose(
        "ps",
        "-q",
        "spark",
    )

    if not container:
        raise RuntimeError(
            "The existing Spark container must be running"
        )

    details = json.loads(
        run_command(
            ["docker", "inspect", container]
        )
    )[0]

    mounts = {
        item["Destination"]: item["Source"]
        for item in details["Mounts"]
    }

    required = (
        "/opt/kloudkart/landing",
        "/opt/kloudkart/checkpoints",
    )

    if not all(path in mounts for path in required):
        raise RuntimeError(
            "Existing streaming mounts were not found"
        )

    return {
        path: mounts[path]
        for path in required
    }


def protected_file_state():
    """Check the original host-mounted files without modifying them."""

    result = {}

    for directory in (
        ROOT / "landing",
        ROOT / "checkpoints" / "shopper_events",
    ):
        if not directory.is_dir():
            raise FileNotFoundError(directory)

        result[str(directory)] = sorted(
            (
                str(path.relative_to(directory)),
                path.stat().st_size,
                path.stat().st_mtime_ns,
            )
            for path in directory.rglob("*")
            if path.is_file()
        )

    return result


def validate_environment():
    required_files = (
        GENERATOR,
        SCHEMA_SQL,
        BATCH_SQL,
        ROOT / "jobs" / "04_stream_shopper_events.py",
    )

    for path in required_files:
        if not path.is_file():
            raise FileNotFoundError(path)

    compose("config", "--quiet")

    processes = compose("top", "spark")

    if "04_stream_shopper_events.py" in processes:
        raise RuntimeError(
            "Stop the normal streaming job before benchmarking"
        )

    writer = compose(
        "exec",
        "-T",
        "spark",
        "printenv",
        "PGUSER",
    )

    if writer != "kk5b_writer":
        raise RuntimeError(
            "The restricted database writer is required"
        )

    free = shutil.disk_usage(
        tempfile.gettempdir()
    ).free

    print(
        f"TEMP_FREE_GIB={free / (1024 ** 3):.2f}"
    )

    return original_paths()


def install_database(database):
    """Install the existing processing logic in the test database."""

    for path in (SCHEMA_SQL, BATCH_SQL):
        database_command(
            database,
            path.read_text(encoding="utf-8-sig"),
        )

    # PostgreSQL roles already exist at cluster level.
    # Grant privileges only inside the temporary database.

    database_command(
        database,
        f"""
        BEGIN;

        REVOKE ALL ON SCHEMA streaming FROM PUBLIC;

        REVOKE ALL ON ALL TABLES
        IN SCHEMA streaming FROM PUBLIC;

        REVOKE ALL ON ALL FUNCTIONS
        IN SCHEMA streaming FROM PUBLIC;

        GRANT CONNECT, TEMPORARY
        ON DATABASE {database}
        TO kk5b_writer;

        GRANT USAGE ON SCHEMA streaming
        TO kk5b_writer;

        GRANT EXECUTE ON FUNCTION
            streaming.prepare_batch()
        TO kk5b_writer;

        GRANT EXECUTE ON FUNCTION
            streaming.apply_batch(
                uuid,
                bigint,
                bigint,
                interval
            )
        TO kk5b_writer;

        GRANT SELECT, INSERT ON
            streaming.raw_events,
            streaming.quarantine,
            streaming.processed_batches
        TO kk5b_writer;

        GRANT UPDATE (event_status)
        ON streaming.raw_events
        TO kk5b_writer;

        GRANT SELECT, INSERT, DELETE
        ON streaming.scoreboard_minute
        TO kk5b_writer;

        GRANT UPDATE (
            views,
            cart_adds,
            purchases,
            updated_at
        )
        ON streaming.scoreboard_minute
        TO kk5b_writer;

        GRANT SELECT ON
            streaming.valid_events,
            streaming.live_scoreboard
        TO kk5b_writer;

        COMMIT;
        """,
    )

    state = baseline(database)

    if any(
        value not in (0, None)
        for value in state.values()
    ):
        raise RuntimeError(
            "Temporary database is not empty"
        )


def start_container(
    name,
    database,
    landing,
    checkpoints,
    original_mounts,
):
    """Start an idle container and verify isolation before Spark starts."""

    environment = os.environ.copy()

    environment.update({
        "PGDATABASE": database,
        "LANDING_DIR": str(landing.resolve()),
        "CHECKPOINT_DIR": str(checkpoints.resolve()),
    })

    compose(
        "run",
        "--no-deps",
        "-d",
        "--name",
        name,
        "spark",
        "sleep",
        "infinity",
        env=environment,
        timeout=120,
    )

    details = json.loads(
        run_command(
            ["docker", "inspect", name]
        )
    )[0]

    mounts = {
        item["Destination"]: item["Source"]
        for item in details["Mounts"]
    }

    for destination, original in original_mounts.items():

        actual = mounts.get(destination)

        if not actual:
            raise RuntimeError(
                f"Missing temporary mount: {destination}"
            )

        if os.path.normcase(actual) == os.path.normcase(original):
            raise RuntimeError(
                f"Protected mount was inherited: {destination}"
            )

    settings = dict(
        entry.split("=", 1)
        for entry in details["Config"]["Env"]
        if "=" in entry
    )

    if settings.get("PGDATABASE") != database:
        raise RuntimeError(
            "Temporary database was not selected"
        )

    if settings.get("PGUSER") != "kk5b_writer":
        raise RuntimeError(
            "Unexpected database writer"
        )

    limits = details["HostConfig"]

    cpus = limits["NanoCpus"] / 1_000_000_000
    memory = limits["Memory"] / (1024 ** 3)

    if cpus <= 0 or memory <= 0:
        raise RuntimeError(
            "Explicit CPU and memory limits are required"
        )

    if cpus != 2 or memory != 4:
        raise RuntimeError(
            f"Expected 2 CPUs and 4 GiB, "
            f"found {cpus} CPUs and {memory} GiB"
        )

    print(f"SPARK_CPUS={cpus:g}")
    print(f"SPARK_MEMORY_GIB={memory:g}")
    print("MOUNT_ISOLATION=PASS")

    identity = run_command([
        "docker",
        "exec",
        name,
        "python3",
        "-c",
        (
            "import psycopg; "
            "c = psycopg.connect(connect_timeout=5); "
            "print(*c.execute("
            "'SELECT current_database(), current_user'"
            ").fetchone()); "
            "c.close()"
        ),
    ])

    if identity != f"{database} kk5b_writer":
        raise RuntimeError(
            "Database identity verification failed"
        )

    print("DATABASE_ISOLATION=PASS")


def job_log(container):
    return run_command([
        "docker",
        "exec",
        container,
        "tail",
        "-n",
        "30",
        "/tmp/kk5b_job.log",
    ])


def start_stream(container, args):
    """Start the existing Job 04 with unchanged processing logic."""

    run_command([
        "docker",
        "exec",
        "-d",
        container,
        "sh",
        "-c",
        (
            'exec spark-submit --master "local[2]" '
            f"{JOB} "
            f"--max-files {args.max_files} "
            f"--trigger-seconds {args.trigger_seconds} "
            f"--late-minutes {args.late_minutes} "
            "> /tmp/kk5b_job.log 2>&1"
        ),
    ])

    deadline = time.monotonic() + args.startup_timeout

    while time.monotonic() < deadline:

        time.sleep(1)

        output = job_log(container)

        if "STREAM_STARTED" in output:
            print("STREAM_STARTED=PASS")
            return

        if (
            "Traceback" in output
            or "STREAM_STOPPED" in output
        ):
            raise RuntimeError(output)

    raise TimeoutError(
        "Streaming application startup timed out"
    )


def count_records(path):
    """Count source records using the generator's CSV contract."""

    with path.open(
        encoding="utf-8-sig",
        newline="",
    ) as stream:

        reader = csv.reader(stream)

        first = next(reader, None)

        if first is None:
            return 0

        header = bool(first) and first[0] == "event_id"

        return (
            int(not header)
            + sum(1 for _ in reader)
        )


def observed_files(database):
    """Read committed file identities from both storage routes."""

    output = database_command(
        database,
        """
        BEGIN READ ONLY;

        SELECT source_file
        FROM streaming.raw_events

        UNION

        SELECT source_file
        FROM streaming.quarantine;

        COMMIT;
        """,
    )

    return set(output.splitlines()) if output else set()


def processed_rows(database):
    output = database_command(
        database,
        """
        BEGIN READ ONLY;

        SELECT coalesce(sum(source_rows), 0)
        FROM streaming.processed_batches;

        COMMIT;
        """,
    )

    return int(output)


def final_validation(database, generated_rows):
    """Verify source accounting, uniqueness and scoreboard accuracy."""

    result = read_json(
        database,
        """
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
        SELECT
            count(*) AS batches,

            count(DISTINCT query_id) AS queries,

            coalesce(sum(source_rows), 0) AS source_rows,

            coalesce(sum(
                new_events
                + duplicate_rows
                + conflicting_rows
                + quarantined_rows
            ), 0) AS accounted_rows,

            coalesce(sum(duplicate_rows), 0) AS duplicates,

            coalesce(sum(conflicting_rows), 0) AS conflicts,

            coalesce(sum(quarantined_rows), 0) AS quarantined,

            (SELECT count(*)
             FROM streaming.valid_events) AS valid_events,

            (SELECT count(DISTINCT event_id)
             FROM streaming.valid_events) AS unique_events,

            (SELECT count(*)
             FROM differences) AS scoreboard_differences,

            (SELECT coalesce(
                sum(views + cart_adds + purchases), 0
             ) FROM actual) AS scoreboard_activity

        FROM streaming.processed_batches
        """,
    )

    checks = {
        "one_query": result["queries"] == 1,
        "all_source_rows": (
            result["source_rows"] == generated_rows
        ),
        "reconciliation": (
            result["source_rows"]
            == result["accounted_rows"]
        ),
        "unique_events": (
            result["valid_events"]
            == result["unique_events"]
        ),
        "scoreboard_groups": (
            result["scoreboard_differences"] == 0
        ),
        "scoreboard_total": (
            result["valid_events"]
            == result["scoreboard_activity"]
        ),
    }

    for name, passed in checks.items():
        status = "PASS" if passed else "FAIL"
        print(f"{name.upper()}={status}")

    return result, all(checks.values())


def run_workload(args, database, landing, staging, container):
    """Generate, deliver and independently observe a bounded workload."""

    # A safety ceiling for unusual generator behaviour.
    max_batches = max(
        10,
        math.ceil(args.rate * args.seconds / 20),
    )

    command = [
        sys.executable,
        str(GENERATOR),
        "--cohort",
        args.cohort,
        "--out",
        str(staging),
        "--rate",
        str(args.rate),
        "--minutes",
        str(args.seconds / 60),
        "--max-batches",
        str(max_batches),
    ]

    log_path = staging.parent / "generator.log"

    arrivals = {}
    timings = {}
    generated_rows = 0
    committed_at_stop = 0
    generation_end = None
    delivery_end = None

    started = time.monotonic()
    next_poll = started

    with log_path.open(
        "w",
        encoding="utf-8",
    ) as log:

        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        try:
            while True:

                now = time.monotonic()

                if (
                    process.poll() is None
                    and now - started > args.seconds + 30
                ):
                    raise TimeoutError(
                        "Generator exceeded its safety timeout"
                    )

                # Only deliver completed generator files.

                for source in sorted(
                    staging.glob("events_*.csv")
                ):

                    if process.poll() is None:
                        partial = staging / (
                            "." + source.name + ".partial"
                        )

                        if partial.exists():
                            continue

                    destination = landing / source.name

                    if destination.exists():
                        raise FileExistsError(
                            destination.name
                        )

                    rows = count_records(source)

                    if rows <= 0:
                        raise RuntimeError(
                            f"Empty file: {source.name}"
                        )

                    arrival = time.monotonic()

                    source.rename(destination)

                    arrivals[destination.name] = arrival
                    generated_rows += rows

                if process.poll() is not None:

                    if process.returncode != 0:
                        raise RuntimeError(
                            "Generator failed. Inspect generator.log"
                        )

                    if generation_end is None:
                        generation_end = time.monotonic()

                    if (
                        delivery_end is None
                        and not any(
                            staging.glob("events_*.csv")
                        )
                    ):
                        delivery_end = time.monotonic()

                        committed_at_stop = processed_rows(
                            database
                        )

                        print(
                            "GENERATION_COMPLETE "
                            f"FILES={len(arrivals)} "
                            f"ROWS={generated_rows} "
                            f"COMMITTED={committed_at_stop}",
                            flush=True,
                        )

                now = time.monotonic()

                if now >= next_poll:

                    visible = observed_files(database)
                    observed = time.monotonic()

                    for name in visible:

                        if (
                            name in arrivals
                            and name not in timings
                        ):
                            timings[name] = (
                                observed - arrivals[name]
                            )

                    current = processed_rows(database)

                    print(
                        f"ELAPSED={observed - started:.1f}s "
                        f"DELIVERED={generated_rows} "
                        f"COMMITTED={current} "
                        f"BACKLOG={generated_rows - current}",
                        flush=True,
                    )

                    if (
                        delivery_end is not None
                        and current == generated_rows
                        and generated_rows > 0
                    ):
                        break

                    if (
                        delivery_end is not None
                        and observed - delivery_end
                        >= args.drain_timeout
                    ):
                        print("DRAIN_TIMEOUT=YES")
                        break

                    next_poll = observed + args.poll

                time.sleep(0.1)

        finally:
            if process.poll() is None:
                process.terminate()

                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    finished = time.monotonic()

    if not arrivals or generation_end is None:
        raise RuntimeError(
            "No completed workload was produced"
        )

    generation_seconds = generation_end - started
    elapsed = finished - started

    validation, correct = final_validation(
        database,
        generated_rows,
    )

    durations = sorted(timings.values())

    missing = len(arrivals) - len(durations)

    if durations:
        median = statistics.median(durations)

        p95 = durations[
            math.ceil(0.95 * len(durations)) - 1
        ]

        worst = durations[-1]

    else:
        median = None
        p95 = None
        worst = None

    misses = sum(
        duration > args.target
        for duration in durations
    )

    achieved = generated_rows / generation_seconds

    processing_rate = (
        committed_at_stop
        / (delivery_end - started)
    )

    overall_rate = (
        validation["source_rows"] / elapsed
    )

    backlog = generated_rows - committed_at_stop

    print("\nLOAD TEST RESULTS")
    print(f"REQUESTED_EPS={args.rate}")
    print(f"ACHIEVED_GENERATOR_EPS={achieved:.2f}")
    print(f"PROCESSING_EPS_DURING_DELIVERY={processing_rate:.2f}")
    print(f"END_TO_END_EPS={overall_rate:.2f}")
    print(f"GENERATION_SECONDS={generation_seconds:.3f}")
    print(f"TOTAL_SECONDS={elapsed:.3f}")
    print(f"FILES_DELIVERED={len(arrivals)}")
    print(f"FILES_MEASURED={len(durations)}")
    print(f"FILES_UNMEASURED={missing}")
    print(f"GENERATED_ROWS={generated_rows}")
    print(f"COMMITTED_ROWS={validation['source_rows']}")
    print(f"BACKLOG_AT_DELIVERY_END={backlog}")
    print(f"DRAIN_SECONDS={finished - delivery_end:.3f}")
    print(f"TARGET_SECONDS={args.target}")
    print(f"TARGET_MISSES={misses}")

    if durations:
        print(f"MEDIAN_SECONDS={median:.3f}")
        print(f"P95_SECONDS={p95:.3f}")
        print(f"WORST_SECONDS={worst:.3f}")

    print(f"DUPLICATES={validation['duplicates']}")
    print(f"CONFLICTS={validation['conflicts']}")
    print(f"QUARANTINED={validation['quarantined']}")
    print(f"VALID_EVENTS={validation['valid_events']}")
    print(
        "SCOREBOARD_DIFFERENCES="
        f"{validation['scoreboard_differences']}"
    )

    freshness_passed = (
        missing == 0
        and misses == 0
        and len(durations) > 0
    )

    print(
        "FRESHNESS=PASS"
        if freshness_passed
        else "FRESHNESS=FAIL"
    )

    print(
        "CORRECTNESS=PASS"
        if correct
        else "CORRECTNESS=FAIL"
    )

    # Report the generator's own measurement independently.

    for line in log_path.read_text(
        encoding="utf-8",
    ).splitlines():
        if line.strip().startswith("achieved "):
            print(f"GENERATOR_REPORT={line.strip()}")

    return correct and freshness_passed


def main():
    args = parse_arguments()

    original_mounts = validate_environment()

    original = admin_database()

    protected_before = baseline(original)
    files_before = protected_file_state()

    run_id = uuid4().hex

    database = TEST_PREFIX + run_id
    container = "kk5b-load-" + run_id

    validate_database_name(database, original)

    directory = Path(
        tempfile.mkdtemp(prefix="kk5b_load_")
    )

    landing = directory / "landing"
    staging = directory / "staging"
    checkpoints = directory / "checkpoints"

    for path in (landing, staging, checkpoints):
        path.mkdir()

    database_created = False
    container_created = False
    passed = False

    print(f"RUN_ID={run_id}")
    print(f"TEST_DATABASE={database}")
    print(f"TEST_DIRECTORY={directory}")
    print(f"REQUESTED_EPS={args.rate}")
    print(f"DURATION_SECONDS={args.seconds}")

    try:
        database_command(
            original,
            f"CREATE DATABASE {database};",
        )

        database_created = True

        install_database(database)

        print("TEST_SCHEMA=PASS")

        container_created = True

        start_container(
            container,
            database,
            landing,
            checkpoints,
            original_mounts,
        )

        start_stream(container, args)

        database_container = compose("ps", "-q", "db").strip()
        if not database_container:
            raise RuntimeError("Database container is not running")

        with ResourceMonitor(container, database_container) as monitor:
            passed = run_workload(
                args,
                database,
                landing,
                staging,
                container,
            )

        passed = passed and monitor.complete

    except Exception as error:
        print(f"LOAD_TEST_ERROR={error}")

        if container_created:
            try:
                print(job_log(container))
            except Exception:
                pass

    finally:
        if container_created:
            result = subprocess.run(
                [
                    "docker",
                    "rm",
                    "-f",
                    container,
                ],
                capture_output=True,
                text=True,
            )

            if result.returncode == 0:
                print("TEST_CONTAINER_REMOVED=PASS")
            elif "No such container" not in result.stderr:
                print("TEST_CONTAINER_REMOVED=FAIL")
                passed = False
                args.keep = True

        if database_created and not args.keep:
            validate_database_name(database, original)

            database_command(
                original,
                f"DROP DATABASE {database};",
            )

            print("TEST_DATABASE_REMOVED=PASS")

        if not args.keep:
            shutil.rmtree(directory)
            print("TEST_DIRECTORY_REMOVED=PASS")

        else:
            print(f"RETAINED_DIRECTORY={directory}")

            if database_created:
                print(f"RETAINED_DATABASE={database}")

        protected_after = baseline(original)
        files_after = protected_file_state()

        if protected_before != protected_after:
            raise RuntimeError(
                "Protected database counts changed"
            )

        if files_before != files_after:
            raise RuntimeError(
                "Protected landing or checkpoint files changed"
            )

        print("ORIGINAL_DATABASE_BASELINE=PASS")
        print("ORIGINAL_FILES_BASELINE=PASS")

    print(
        "LOAD_TEST=PASS"
        if passed
        else "LOAD_TEST=FAIL"
    )

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())