#!/usr/bin/env python3
"""Catch up isolated scoreboard generations after new accepted activity."""

import argparse
import json
import os
import re
import sys

from datetime import timezone
from pathlib import Path

from pyspark.sql import functions as F


PROJECT_ROOT = Path("/opt/kloudkart")
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session

from run_scoreboard_migration import (
    EVENT_SCHEMA,
    connect,
    migration_paths,
    publish_batch,
    require,
    source_summary,
    validate_checkpoints,
    validate_versions,
)


def arguments():
    parser = argparse.ArgumentParser(
        description="Catch up isolated migration scoreboards."
    )

    parser.add_argument(
        "--database",
        required=True,
    )

    return parser.parse_args()


def validate_environment(database):
    """Reject operational databases and missing migration state."""

    require(
        re.fullmatch(
            r"kk5b_load_[0-9a-f]{32}",
            database,
        ) is not None,
        "An isolated database is required",
    )

    require(
        os.environ.get("PGDATABASE") == database,
        "Unexpected database configuration",
    )

    paths = migration_paths()

    require(
        (paths["source"] / "history.json").is_file(),
        "The original accepted history is missing",
    )

    validate_checkpoints(paths)

    return paths


def checkpoint_identity(path):
    metadata = json.loads(
        (path / "metadata").read_text(
            encoding="utf-8"
        )
    )

    return metadata["id"]


def export_additional_events(connection, source):
    """Export accepted events absent from the original snapshot."""

    history = source / "history.json"

    destination = source / "additional.json"
    temporary = source / "_additional.tmp"

    require(
        not destination.exists(),
        "Additional delivery already exported",
    )

    require(
        not temporary.exists(),
        "An unfinished delivery export exists",
    )

    with connection.transaction():
        with connection.cursor() as cursor:

            cursor.execute("""
                SET TRANSACTION ISOLATION LEVEL
                REPEATABLE READ
            """)

            accepted = source_summary(cursor)

            cursor.execute("""
                CREATE TEMPORARY TABLE original_history (
                    event_id text PRIMARY KEY,
                    minute_start timestamptz NOT NULL,
                    category text NOT NULL,
                    device text NOT NULL,
                    event_type text NOT NULL
                )
                ON COMMIT DROP
            """)

            with cursor.copy("""
                COPY original_history (
                    event_id,
                    minute_start,
                    category,
                    device,
                    event_type
                )
                FROM STDIN
            """) as copy:

                with history.open(
                    encoding="utf-8"
                ) as input_file:

                    for line in input_file:
                        record = json.loads(line)

                        copy.write_row((
                            record["event_id"],
                            record["minute_start"],
                            record["category"],
                            record["device"],
                            record["event_type"],
                        ))

            cursor.execute("""
                SELECT count(*)
                FROM original_history
            """)

            original = cursor.fetchone()[0]

            require(
                original > 0,
                "Original history is empty",
            )

            cursor.execute("""
                SELECT count(*)
                FROM original_history AS h

                LEFT JOIN streaming.valid_events AS v
                    ON v.event_id = h.event_id

                WHERE v.event_id IS NULL
                   OR v.minute_start IS DISTINCT FROM h.minute_start
                   OR v.category IS DISTINCT FROM h.category
                   OR v.event_type IS DISTINCT FROM h.event_type
                   OR coalesce(
                       nullif(lower(btrim(v.device)), ''),
                       'unknown'
                   ) IS DISTINCT FROM h.device
            """)

            changed = cursor.fetchone()[0]

            require(
                changed == 0,
                "Previously accepted history changed. "
                "A full reconstruction is required.",
            )

            expected = accepted - original

            require(
                expected > 0,
                "No additional accepted events found",
            )

            print(f"ORIGINAL_EVENTS={original}")
            print(f"CURRENT_EVENTS={accepted}")
            print(f"CHANGED_HISTORICAL_EVENTS={changed}")

        written = 0

        try:
            with connection.cursor(
                name="migration_additional_events"
            ) as cursor:

                cursor.execute("""
                    SELECT
                        v.event_id,
                        v.minute_start,
                        v.category,
                        coalesce(
                            nullif(lower(btrim(v.device)), ''),
                            'unknown'
                        ) AS device,
                        v.event_type

                    FROM streaming.valid_events AS v

                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM original_history AS h
                        WHERE h.event_id = v.event_id
                    )

                    ORDER BY v.event_id
                """)

                with temporary.open(
                    "x",
                    encoding="utf-8",
                ) as output:

                    for row in cursor:

                        event_id, minute, category, device, action = row

                        record = {
                            "event_id": event_id,
                            "minute_start": minute.astimezone(
                                timezone.utc
                            ).isoformat(),
                            "category": category,
                            "device": device,
                            "event_type": action,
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
                "Additional event export failed reconciliation",
            )

            temporary.replace(destination)

        except Exception:
            temporary.unlink(missing_ok=True)
            raise

    print(f"ADDITIONAL_ACCEPTED_EVENTS={written}")
    print("HISTORY_PRESERVATION=PASS")


def resume_version(spark, database, paths, version):
    """Resume the matching stateful checkpoint without resetting it."""

    checkpoint = paths[f"v{version}"]

    original_id = checkpoint_identity(checkpoint)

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

    try:
        require(
            str(query.id) == original_id,
            "Aggregation query identity changed",
        )

        query.awaitTermination()

    finally:
        if query.isActive:
            query.stop()

    require(
        checkpoint_identity(checkpoint) == original_id,
        "Checkpoint identity changed after catch-up",
    )

    print(
        f"VERSION={version} "
        f"QUERY_ID={original_id} "
        "CHECKPOINT_CONTINUITY=PASS"
    )


def main():
    args = arguments()

    paths = validate_environment(
        args.database
    )

    with connect(args.database) as connection:

        with connection.transaction():
            with connection.cursor() as cursor:

                cursor.execute("""
                    SELECT version_number
                    FROM migration_drill.reporting_version
                    WHERE singleton
                """)

                current = cursor.fetchone()[0]

                require(
                    current == 1,
                    "Version 1 must remain published during catch-up",
                )

        export_additional_events(
            connection,
            paths["source"],
        )

        spark = build_spark_session(
            "05B-Scoreboard-Catch-Up"
        )

        try:
            resume_version(
                spark,
                args.database,
                paths,
                1,
            )

            resume_version(
                spark,
                args.database,
                paths,
                2,
            )

        finally:
            spark.stop()

        with connection.transaction():
            with connection.cursor() as cursor:

                cursor.execute("""
                    SET TRANSACTION ISOLATION LEVEL
                    REPEATABLE READ READ ONLY
                """)

                validate_versions(cursor)

                cursor.execute("""
                    SELECT
                        count(*),
                        sum(views),
                        sum(cart_adds),
                        sum(purchases)
                    FROM migration_drill.published_scoreboard
                """)

                groups, views, carts, purchases = cursor.fetchone()

                print(
                    f"PUBLISHED_GROUPS={groups} "
                    f"VIEWS={views} "
                    f"CARTS={carts} "
                    f"PURCHASES={purchases}"
                )

    print("SUBSEQUENT_ARRIVAL_CATCH_UP=PASS")


if __name__ == "__main__":
    main()