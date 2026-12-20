#!/usr/bin/env python3
"""Rehearse a stateful scoreboard migration in an isolated database."""

import argparse
import json
import os
import re
import sys

from datetime import timezone
from pathlib import Path

import psycopg

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)


PROJECT_ROOT = Path("/opt/kloudkart")
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("minute_start", StringType(), False),
    StructField("category", StringType(), False),
    StructField("device", StringType(), False),
    StructField("event_type", StringType(), False),
])


def require(condition, message):
    """Fail immediately when a migration safeguard is violated."""

    if not condition:
        raise RuntimeError(message)


def arguments():
    parser = argparse.ArgumentParser(
        description="Run an isolated scoreboard migration."
    )

    parser.add_argument(
        "--database",
        required=True,
        help="Expected isolated incident database.",
    )

    parser.add_argument(
        "--mode",
        required=True,
        choices=(
            "baseline",
            "rebuild",
            "validate",
            "switch",
            "rollback",
        ),
    )

    return parser.parse_args()


def connect(database):
    """Connect using the existing restricted writer credentials."""

    require(
        re.fullmatch(
            r"kk5b_load_[0-9a-f]{32}",
            database,
        ) is not None,
        "An isolated rehearsal database is required",
    )

    require(
        os.environ.get("PGDATABASE") == database,
        "Container database does not match the requested database",
    )

    connection = psycopg.connect(
        connect_timeout=5,
        application_name="05B-Scoreboard-Migration",
        options="-c timezone=UTC -c lock_timeout=10000",
    )

    try:
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT
                        current_database(),
                        current_user,
                        to_regnamespace(
                            'migration_drill'
                        ) IS NOT NULL
                """)

                actual, user, installed = cursor.fetchone()

                require(
                    actual == database,
                    "Unexpected database connection",
                )

                require(
                    user == "kk5b_writer",
                    "Restricted streaming writer required",
                )

                require(
                    installed,
                    "Migration schema is missing",
                )

        return connection

    except Exception:
        connection.close()
        raise


def migration_paths():
    """Keep all migration artifacts outside ingestion checkpoints."""

    root = Path(
        os.environ["CHECKPOINT_DIR"]
    ).resolve()

    require(
        root.is_dir(),
        "Checkpoint root is unavailable",
    )

    workspace = root / "migration_drill"

    require(
        not workspace.is_symlink(),
        "Migration workspace cannot be a symbolic link",
    )

    workspace.mkdir(exist_ok=True)

    return {
        "source": workspace / "accepted_history",
        "v1": workspace / "scoreboard_v1",
        "v2": workspace / "scoreboard_v2",
    }


def source_summary(cursor):
    """Return reconciled source and accepted-event totals."""

    cursor.execute("""
        SELECT
            count(*),
            count(DISTINCT event_id),
            min(event_date),
            max(event_date)
        FROM streaming.valid_events
    """)

    rows, unique_rows, earliest, latest = cursor.fetchone()

    require(
        rows > 0,
        "Accepted history is empty",
    )

    require(
        rows == unique_rows,
        "Accepted event identifiers are not unique",
    )

    cursor.execute("""
        SELECT
            coalesce(sum(source_rows), 0),
            coalesce(sum(
                new_events
                + duplicate_rows
                + conflicting_rows
                + quarantined_rows
            ), 0)
        FROM streaming.processed_batches
    """)

    source, accounted = cursor.fetchone()

    require(
        source == accounted,
        "Source reconciliation failed",
    )

    print(
        f"SOURCE_ROWS={source} "
        f"VALID_EVENTS={rows} "
        f"UNIQUE_EVENTS={unique_rows}"
    )

    print(
        f"EARLIEST_BUSINESS_DATE={earliest} "
        f"LATEST_BUSINESS_DATE={latest}"
    )

    cursor.execute("""
        SELECT
            event_date,
            count(*)
        FROM streaming.valid_events
        GROUP BY event_date
        ORDER BY event_date
    """)

    for day, count in cursor:
        print(
            f"BUSINESS_DATE={day} "
            f"ACCEPTED_EVENTS={count}"
        )

    return rows


def export_history(connection, source):
    """Publish one consistent accepted-event snapshot."""

    require(
        not source.exists(),
        "Accepted history already exists",
    )

    source.mkdir()

    temporary = source / "_history.tmp"
    destination = source / "history.json"

    try:
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute("""
                    SET TRANSACTION ISOLATION LEVEL
                    REPEATABLE READ READ ONLY
                """)

                expected = source_summary(cursor)

            written = 0

            with connection.cursor(
                name="accepted_history_export"
            ) as cursor:

                cursor.execute("""
                    SELECT
                        event_id,
                        minute_start,
                        category,
                        coalesce(
                            nullif(lower(btrim(device)), ''),
                            'unknown'
                        ) AS device,
                        event_type
                    FROM streaming.valid_events
                    ORDER BY event_id
                """)

                with temporary.open(
                    "x",
                    encoding="utf-8",
                ) as output:

                    for row in cursor:

                        (
                            event_id,
                            minute,
                            category,
                            device,
                            event_type,
                        ) = row

                        record = {
                            "event_id": event_id,
                            "minute_start": minute.astimezone(
                                timezone.utc
                            ).isoformat(),
                            "category": category,
                            "device": device,
                            "event_type": event_type,
                        }

                        output.write(
                            json.dumps(
                                record,
                                separators=(",", ":"),
                            )
                            + "\n"
                        )

                        written += 1

            require(
                written == expected,
                "History export count mismatch",
            )

        temporary.replace(destination)

        print(f"HISTORY_EXPORTED={written}")

    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def publish_batch(batch, batch_id, database, version):
    """Replace one isolated aggregation result atomically."""

    if batch.isEmpty():
        return

    if version == 1:
        table = "migration_drill.scoreboard_v1"

        columns = (
            "minute_start",
            "category",
            "views",
            "cart_adds",
            "purchases",
        )

    else:
        table = "migration_drill.scoreboard_v2"

        columns = (
            "minute_start",
            "category",
            "device",
            "views",
            "cart_adds",
            "purchases",
        )

    selected = batch.select(*columns)

    with connect(database) as connection:
        with connection.transaction():
            with connection.cursor() as cursor:

                cursor.execute(
                    f"DELETE FROM {table}"
                )

                copied = 0

                copy_sql = (
                    f"COPY {table} "
                    f"({', '.join(columns)}) "
                    "FROM STDIN"
                )

                with cursor.copy(copy_sql) as copy:
                    for row in selected.toLocalIterator(
                        prefetchPartitions=False
                    ):
                        copy.write_row(tuple(row))
                        copied += 1

                require(
                    copied > 0,
                    "No aggregate groups were written",
                )

                differences = version_differences(
                    cursor,
                    version,
                )

                require(
                    differences == 0,
                    "Written aggregation differs from accepted history",
                )

    print(
        f"VERSION={version} "
        f"BATCH={batch_id} "
        f"GROUPS={copied} "
        "OUTCOME=COMMITTED"
    )


def build_version(database, paths, version):
    """Create a separate stateful aggregation generation."""

    checkpoint = paths[f"v{version}"]

    require(
        not checkpoint.exists(),
        f"Version {version} checkpoint already exists",
    )

    require(
        (paths["source"] / "history.json").is_file(),
        "Accepted history snapshot is missing",
    )

    spark = build_spark_session(
        f"05B-Scoreboard-Migration-V{version}"
    )

    try:
        events = (
            spark.readStream
            .schema(EVENT_SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(paths["source"]))
            .withColumn(
                "minute_start",
                F.to_timestamp("minute_start"),
            )
        )

        keys = [
            "minute_start",
            "category",
        ]

        if version == 2:
            keys.append("device")

        scoreboard = (
            events.groupBy(*keys)
            .agg(
                F.count(
                    F.when(
                        F.col("event_type") == "view",
                        1,
                    )
                ).alias("views"),

                F.count(
                    F.when(
                        F.col("event_type") == "add_to_cart",
                        1,
                    )
                ).alias("cart_adds"),

                F.count(
                    F.when(
                        F.col("event_type") == "purchase",
                        1,
                    )
                ).alias("purchases"),
            )
        )

        def write_results(batch, batch_id):
            publish_batch(
                batch,
                batch_id,
                database,
                version,
            )

        query = (
            scoreboard.writeStream
            .queryName(f"migration_scoreboard_v{version}")
            .outputMode("complete")
            .option(
                "checkpointLocation",
                str(checkpoint),
            )
            .foreachBatch(write_results)
            .trigger(availableNow=True)
            .start()
        )

        print(
            f"VERSION={version} "
            f"QUERY_ID={query.id} "
            f"CHECKPOINT={checkpoint}",
            flush=True,
        )

        query.awaitTermination()

        require(
            (checkpoint / "metadata").is_file(),
            "Checkpoint metadata was not created",
        )

        require(
            (checkpoint / "state").is_dir(),
            "Stateful aggregation checkpoint is missing",
        )

        print(f"VERSION_{version}_STATE=PASS")

    finally:
        spark.stop()


def version_differences(cursor, version):
    """Compare every reporting group against accepted activity."""

    require(
        version in (1, 2),
        "Unsupported scoreboard version",
    )

    table = f"migration_drill.scoreboard_v{version}"
    expected = f"migration_drill.expected_v{version}"

    cursor.execute(f"""
        SELECT count(*)
        FROM (
            (
                SELECT * FROM {expected}
                EXCEPT ALL
                SELECT * FROM {table}
            )
            UNION ALL
            (
                SELECT * FROM {table}
                EXCEPT ALL
                SELECT * FROM {expected}
            )
        ) AS differences
    """)

    return cursor.fetchone()[0]


def validate_versions(cursor):
    """Validate history reconstruction and reporting equivalence."""

    accepted = source_summary(cursor)

    for version in (1, 2):

        differences = version_differences(
            cursor,
            version,
        )

        require(
            differences == 0,
            f"Version {version} reconciliation failed",
        )

        cursor.execute(f"""
            SELECT
                count(*),
                coalesce(sum(views), 0),
                coalesce(sum(cart_adds), 0),
                coalesce(sum(purchases), 0)
            FROM migration_drill.scoreboard_v{version}
        """)

        groups, views, carts, purchases = cursor.fetchone()

        require(
            views + carts + purchases == accepted,
            f"Version {version} activity total mismatch",
        )

        print(
            f"VERSION={version} "
            f"GROUPS={groups} "
            f"VIEWS={views} "
            f"CARTS={carts} "
            f"PURCHASES={purchases} "
            f"DIFFERENCES={differences}"
        )

    cursor.execute("""
        WITH reconstructed AS (
            SELECT
                minute_start,
                category,
                sum(views) AS views,
                sum(cart_adds) AS cart_adds,
                sum(purchases) AS purchases
            FROM migration_drill.scoreboard_v2
            GROUP BY minute_start, category
        ),
        original AS (
            SELECT
                minute_start,
                category,
                views,
                cart_adds,
                purchases
            FROM streaming.live_scoreboard
        )
        SELECT count(*)
        FROM (
            (
                SELECT * FROM original
                EXCEPT ALL
                SELECT * FROM reconstructed
            )
            UNION ALL
            (
                SELECT * FROM reconstructed
                EXCEPT ALL
                SELECT * FROM original
            )
        ) AS differences
    """)

    differences = cursor.fetchone()[0]

    require(
        differences == 0,
        "Revised scoreboard does not preserve original activity",
    )

    print("HISTORY_REBUILD=PASS")
    print("DEVICE_ROLLUP=PASS")
    print("SCOREBOARD_RECONCILIATION=PASS")


def validate_checkpoints(paths):
    """Confirm that the two aggregation generations are distinct."""

    identities = {}

    for version in (1, 2):

        checkpoint = paths[f"v{version}"]

        metadata = json.loads(
            (checkpoint / "metadata").read_text(
                encoding="utf-8"
            )
        )

        require(
            (checkpoint / "state").is_dir(),
            f"Version {version} state is missing",
        )

        identities[version] = metadata["id"]

        print(
            f"VERSION={version} "
            f"CHECKPOINT_QUERY_ID={metadata['id']}"
        )

    require(
        identities[1] != identities[2],
        "Aggregation generations reused the same query identity",
    )

    print("CHECKPOINT_SEPARATION=PASS")


def switch_reporting(connection, target):
    """Switch the isolated reporting interface atomically."""

    require(
        target in (1, 2),
        "Unsupported reporting version",
    )

    with connection.transaction():
        with connection.cursor() as cursor:

            cursor.execute("""
                SET TRANSACTION ISOLATION LEVEL
                REPEATABLE READ
            """)

            cursor.execute("""
                SELECT version_number
                FROM migration_drill.reporting_version
                WHERE singleton
                FOR UPDATE
            """)

            current = cursor.fetchone()[0]

            require(
                current != target,
                f"Version {target} is already published",
            )

            validate_versions(cursor)

            cursor.execute("""
                UPDATE migration_drill.reporting_version
                SET version_number = %s,
                    switched_at = clock_timestamp()
                WHERE singleton
            """, (target,))

            require(
                cursor.rowcount == 1,
                "Reporting version change failed",
            )

            cursor.execute("""
                SELECT
                    count(*),
                    coalesce(sum(views), 0),
                    coalesce(sum(cart_adds), 0),
                    coalesce(sum(purchases), 0)
                FROM migration_drill.published_scoreboard
            """)

            groups, views, carts, purchases = cursor.fetchone()

            cursor.execute("""
                SELECT count(*)
                FROM streaming.valid_events
            """)

            accepted = cursor.fetchone()[0]

            require(
                views + carts + purchases == accepted,
                "Published scoreboard total mismatch",
            )

            print(
                f"PREVIOUS_VERSION={current} "
                f"PUBLISHED_VERSION={target} "
                f"GROUPS={groups} "
                f"ACTIVITY={accepted}"
            )

    if target == 2:
        print("SWITCHOVER=PASS")
    else:
        print("ROLLBACK=PASS")


def main():
    args = arguments()
    paths = migration_paths()

    with connect(args.database) as connection:

        if args.mode == "baseline":

            export_history(
                connection,
                paths["source"],
            )

            build_version(
                args.database,
                paths,
                1,
            )

        elif args.mode == "rebuild":

            require(
                (paths["v1"] / "metadata").is_file(),
                "Original aggregation checkpoint is missing",
            )

            build_version(
                args.database,
                paths,
                2,
            )

            validate_checkpoints(paths)

        elif args.mode == "validate":

            validate_checkpoints(paths)

            with connection.transaction():
                with connection.cursor() as cursor:

                    cursor.execute("""
                        SET TRANSACTION ISOLATION LEVEL
                        REPEATABLE READ READ ONLY
                    """)

                    validate_versions(cursor)

        elif args.mode == "switch":

            validate_checkpoints(paths)

            switch_reporting(
                connection,
                2,
            )

        elif args.mode == "rollback":

            validate_checkpoints(paths)

            switch_reporting(
                connection,
                1,
            )

    print(f"MODE={args.mode} STATUS=SUCCESS")


if __name__ == "__main__":
    main()