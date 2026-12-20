#!/usr/bin/env python3
"""Stream shopper activity into PostgreSQL using validated micro-batches."""

import argparse
import os
import sys
import threading
import time

from datetime import timedelta
from pathlib import Path
from uuid import UUID

import psycopg

from pyspark import StorageLevel
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session

from common.source_reader import (
    FILE_PATTERN,
    FILE_SCHEMA,
    LANDING_DIR,
    inspect_lines,
    parse_records,
)

from common.event_profile import enrich_records


CHECKPOINT_ROOT = Path(
    os.getenv(
        "CHECKPOINT_DIR",
        str(PROJECT_ROOT / "checkpoints"),
    )
)

QUERY_NAME = "shopper_events_v1"

DEFAULT_CHECKPOINT = CHECKPOINT_ROOT / QUERY_NAME


COPY_COLUMNS = (
    "source_file",
    "source_content_hash",
    "source_line",
    "landed_at",
    "raw_line",
    "event_id",
    "event_ts",
    "session_id",
    "customer_id",
    "product_id",
    "category_raw",
    "category",
    "event_type_raw",
    "event_type",
    "quantity",
    "currency_raw",
    "unit_price_ghs",
    "device",
    "city",
    "ab_variant",
    "structural_issue",
    "reason_detail",
)


COPY_STATEMENT = """
    COPY pg_temp.staging_events (
        source_file,
        source_content_hash,
        source_line,
        landed_at,
        raw_line,
        event_id,
        event_ts,
        session_id,
        customer_id,
        product_id,
        category_raw,
        category,
        event_type_raw,
        event_type,
        quantity,
        currency_raw,
        unit_price_ghs,
        device,
        city,
        ab_variant,
        structural_issue,
        reason_detail
    )
    FROM STDIN
"""


def positive_integer(value):
    """Reject invalid operational settings."""

    number = int(value)

    if number <= 0:
        raise argparse.ArgumentTypeError(
            "Value must be a positive integer"
        )

    return number


def arguments():
    parser = argparse.ArgumentParser(
        description="Stream Kloud Kart shopper activity."
    )

    parser.add_argument(
        "--trigger-seconds",
        type=positive_integer,
        default=5,
        help="Continuous processing trigger interval.",
    )

    parser.add_argument(
        "--max-files",
        type=positive_integer,
        default=10,
        help="Maximum number of files in a micro-batch.",
    )

    parser.add_argument(
        "--late-minutes",
        type=positive_integer,
        default=30,
        help="Age beyond which an eligible event is marked late.",
    )

    parser.add_argument(
        "--checkpoint",
        type=Path,
        default=DEFAULT_CHECKPOINT,
        help="Persistent checkpoint directory for this query.",
    )

    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process available files and stop.",
    )

    return parser.parse_args()


def check_directories(checkpoint):
    """Protect source files and existing streaming state."""

    landing = LANDING_DIR.resolve()
    checkpoint = checkpoint.resolve()

    if not landing.is_dir():
        raise FileNotFoundError(
            f"Landing directory does not exist: {landing}"
        )

    if (
        landing == checkpoint
        or landing in checkpoint.parents
        or checkpoint in landing.parents
    ):
        raise ValueError(
            "Landing and checkpoint directories must be separate"
        )

    if checkpoint.exists() and not checkpoint.is_dir():
        raise ValueError(
            "Checkpoint location must be a directory"
        )

    checkpoint.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    if not os.access(checkpoint.parent, os.W_OK):
        raise PermissionError(
            "Checkpoint parent directory is not writable"
        )

    return checkpoint


def check_database():
    """Verify that the runtime account can use the existing writer."""

    with psycopg.connect(connect_timeout=5) as connection:
        with connection.cursor() as cursor:

            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute("""
                SELECT
                    current_database(),
                    current_user,
                    rolsuper,
                    rolcreatedb,
                    rolcreaterole,
                    rolreplication,
                    rolbypassrls
                FROM pg_roles
                WHERE rolname = current_user
            """)

            identity = cursor.fetchone()

            if identity is None:
                raise RuntimeError(
                    "Database runtime identity is unavailable"
                )

            database, user, *administrative_flags = identity

            if any(administrative_flags):
                raise RuntimeError(
                    "A restricted database writer is required"
                )

            cursor.execute("""
                SELECT
                    has_database_privilege(
                        current_database(),
                        'TEMP'
                    ),

                    has_function_privilege(
                        'streaming.prepare_batch()',
                        'EXECUTE'
                    ),

                    has_function_privilege(
                        'streaming.apply_batch(uuid,bigint,bigint,interval)',
                        'EXECUTE'
                    ),

                    has_table_privilege(
                        'streaming.processed_batches',
                        'SELECT'
                    ),

                    has_table_privilege(
                        'streaming.raw_events',
                        'INSERT'
                    ),

                    has_column_privilege(
                        'streaming.raw_events',
                        'event_status',
                        'UPDATE'
                    )
            """)

            permissions = cursor.fetchone()

            if permissions is None or not all(permissions):
                raise PermissionError(
                    "Required streaming writer permissions are missing"
                )

            print(
                f"DATABASE={database} "
                f"WRITER={user} "
                "DATABASE_CHECK=PASS",
                flush=True,
            )


def read_stream(spark, max_files):
    """Read newly arriving generator files using an explicit schema."""

    return (
        spark.readStream
        .format("binaryFile")
        .schema(FILE_SCHEMA)
        .option("pathGlobFilter", FILE_PATTERN)
        .option("maxFilesPerTrigger", max_files)
        .option("latestFirst", "false")
        .load(str(LANDING_DIR))
    )


def prepare_files(batch):
    """Retain physical source identity and the original file contents."""

    return (
        batch
        .select(
            F.regexp_extract(
                "path", r"([^/]+)$", 1
            ).alias("file_name"),

            F.col(
                "modificationTime"
            ).alias("file_modified_at"),

            F.col("length").alias("file_bytes"),

            F.unhex(
                F.sha2(F.col("content"), 256)
            ).alias("source_content_hash"),

            F.decode(
                F.col("content"),
                "UTF-8",
            ).alias("content"),
        )
    )


def prepare_source_records(files):
    """Identify input records while preserving malformed source lines."""

    lines = inspect_lines(files)

    # A recognised first-line header is metadata.
    # Embedded headers and blank records remain accountable.
    recognised_header = (
        (F.col("line_number") == 1)
        & F.col("structure").isin(
            "standard_header",
            "different_header",
        )
        & F.col("layout").isin(
            "standard",
            "extended",
        )
    )

    records = lines.filter(~recognised_header)

    return records


def transform_records(records, files):
    """Apply shared parsing and business-field transformations."""

    parsed = parse_records(records)

    enriched = enrich_records(parsed)

    metadata = files.select(
        "file_name",
        "source_content_hash",
    )

    transformed = enriched.join(
        F.broadcast(metadata),
        "file_name",
        "inner",
    )

    structural_issue = (
        F.when(
            F.col("structure") == "short_record",
            F.lit("SHORT_RECORD"),
        )
        .when(
            F.col("structure") == "extra_fields",
            F.lit("EXTRA_FIELDS"),
        )
        .when(
            F.col("structure") == "invalid_quoting",
            F.lit("INVALID_QUOTING"),
        )
        .when(
            F.col("structure") == "unsupported_layout",
            F.lit("UNSUPPORTED_LAYOUT"),
        )
        .when(
            F.col("structure") == "different_header",
            F.lit("UNSUPPORTED_LAYOUT"),
        )
        .when(
            F.col("structure") == "embedded_header",
            F.lit("EMBEDDED_HEADER"),
        )
        .when(
            F.col("structure") == "blank_line",
            F.lit("BLANK_LINE"),
        )
        .when(
            F.col("structure") != "expected_width",
            F.lit("UNSUPPORTED_LAYOUT"),
        )
    )

    staged = (
        transformed
        .withColumn(
            "structural_issue",
            structural_issue,
        )
        .withColumn(
            "reason_detail",
            F.when(
                F.col("structural_issue").isNotNull(),
                F.concat(
                    F.lit("Observed fields: "),
                    F.col("field_count").cast("string"),
                    F.lit(", expected fields: "),
                    F.col("expected_width").cast("string"),
                    F.lit(", layout: "),
                    F.col("layout"),
                ),
            ),
        )
        .select(
            F.col("file_name").alias("source_file"),
            "source_content_hash",
            F.col("line_number").cast("long").alias(
                "source_line"
            ),

            # Preserve UTC when transferring Spark timestamps
            # through the Python database driver.
            F.date_format(
                "file_modified_at",
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'",
            ).alias("landed_at"),

            "raw_line",

            F.col("event_key").alias("event_id"),

            F.date_format(
                "event_ts",
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'",
            ).alias("event_ts"),

            "session_id",
            "customer_id",

            F.col("product_id_value").alias("product_id"),

            F.col("category").alias("category_raw"),
            F.col("category_group").alias("category"),

            F.col("event_type").alias("event_type_raw"),
            F.col("event_group").alias("event_type"),

            F.col("quantity_value").alias("quantity"),
            F.col("currency").alias("currency_raw"),
            F.col("price_ghs").alias("unit_price_ghs"),

            "device",
            "city",
            "ab_variant",
            "structural_issue",
            "reason_detail",
        )
    )

    if tuple(staged.columns) != COPY_COLUMNS:
        raise RuntimeError(
            "Transformed columns do not match PostgreSQL staging"
        )

    return staged


def write_to_postgres(
    staged,
    query_id,
    batch_id,
    expected_rows,
    late_after,
):
    """Apply one micro-batch through a single database transaction."""

    transferred = 0

    with psycopg.connect(connect_timeout=5) as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SET LOCAL TIME ZONE 'UTC'"
            )

            cursor.execute(
                "SET LOCAL lock_timeout = '10s'"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '120s'"
            )

            cursor.execute(
                "SELECT streaming.prepare_batch()"
            )

            with cursor.copy(COPY_STATEMENT) as copy:

                for row in staged.toLocalIterator(
                    prefetchPartitions=False
                ):
                    copy.write_row(tuple(row))
                    transferred += 1

            if transferred != expected_rows:
                raise RuntimeError(
                    f"Expected {expected_rows} source records, "
                    f"transferred {transferred}"
                )

            cursor.execute(
                """
                SELECT streaming.apply_batch(
                    %s,
                    %s,
                    %s,
                    %s
                )
                """,
                (
                    query_id,
                    batch_id,
                    expected_rows,
                    late_after,
                ),
            )

            applied = cursor.fetchone()[0]

            cursor.execute(
                """
                SELECT
                    source_rows,
                    new_events,
                    duplicate_rows,
                    conflicting_rows,
                    quarantined_rows
                FROM streaming.processed_batches
                WHERE query_id = %s
                  AND batch_id = %s
                """,
                (
                    query_id,
                    batch_id,
                ),
            )

            result = cursor.fetchone()

            if result is None:
                raise RuntimeError(
                    "Processed batch record is missing"
                )

            source_rows, new, duplicates, conflicts, quarantine = result

            if source_rows != expected_rows:
                raise RuntimeError(
                    "Stored batch count differs from source count"
                )

            if source_rows != (
                new + duplicates + conflicts + quarantine
            ):
                raise RuntimeError(
                    "Post-write batch reconciliation failed"
                )

    # The connection context has committed successfully.
    return applied, result


def process_batch(
    batch,
    batch_id,
    query_id,
    late_after,
):
    """Read, transform and validate one streaming micro-batch."""

    started = time.monotonic()

    files = prepare_files(batch).persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:
        file_count = files.count()

        if file_count == 0:
            print(
                f"BATCH_ID={batch_id} "
                "STATUS=NO_INPUT_FILES",
                flush=True,
            )
            return

        duplicate_files = (
            files
            .groupBy("file_name")
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        if duplicate_files:
            raise RuntimeError(
                "Repeated source filenames within a micro-batch"
            )

        empty_files = (
            files
            .filter(F.col("file_bytes") == 0)
            .count()
        )

        if empty_files:
            print(
                f"BATCH_ID={batch_id} "
                f"EMPTY_FILES={empty_files}",
                flush=True,
            )

        records = prepare_source_records(files).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        try:
            expected_rows = records.count()

            print(
                f"BATCH_ID={batch_id} "
                f"FILES={file_count} "
                f"SOURCE_ROWS={expected_rows}",
                flush=True,
            )

            staged = transform_records(
                records,
                files,
            )

            applied, result = write_to_postgres(
                staged=staged,
                query_id=query_id,
                batch_id=batch_id,
                expected_rows=expected_rows,
                late_after=late_after,
            )

            source_rows, new, duplicates, conflicts, quarantine = result

            duration = time.monotonic() - started

            status = (
                "COMMITTED"
                if applied
                else "ALREADY_COMMITTED"
            )

            print(
                f"QUERY_ID={query_id} "
                f"BATCH_ID={batch_id} "
                f"SOURCE_ROWS={source_rows} "
                f"NEW={new} "
                f"DUPLICATES={duplicates} "
                f"CONFLICTS={conflicts} "
                f"QUARANTINE={quarantine} "
                f"DURATION_SECONDS={duration:.3f} "
                "RECONCILIATION=PASS "
                f"STATUS={status}",
                flush=True,
            )

        finally:
            records.unpersist(blocking=True)

    finally:
        files.unpersist(blocking=True)


def start_stream(spark, args, checkpoint):
    """Start a persistent Structured Streaming query."""

    source = read_stream(
        spark,
        args.max_files,
    )

    late_after = timedelta(
        minutes=args.late_minutes
    )

    query_ready = threading.Event()
    query_identity = {}

    def handle_batch(batch, batch_id):
        # The first callback can begin before start() returns.
        if not query_ready.wait(timeout=60):
            raise RuntimeError(
                "Streaming query identity was not initialised"
            )

        if "id" not in query_identity:
            raise RuntimeError(
                "Persistent streaming query ID is unavailable"
            )

        process_batch(
            batch=batch,
            batch_id=batch_id,
            query_id=query_identity["id"],
            late_after=late_after,
        )

    writer = (
        source.writeStream
        .queryName(QUERY_NAME)
        .option(
            "checkpointLocation",
            str(checkpoint),
        )
        .foreachBatch(handle_batch)
    )

    if args.available_now:
        writer = writer.trigger(
            availableNow=True
        )
    else:
        writer = writer.trigger(
            processingTime=f"{args.trigger_seconds} seconds"
        )

    query = writer.start()

    try:
        query_identity["id"] = UUID(str(query.id))

    finally:
        query_ready.set()

    print(
        f"QUERY_ID={query.id} "
        f"RUN_ID={query.runId} "
        f"CHECKPOINT={checkpoint}",
        flush=True,
    )

    return query


def main():
    args = arguments()

    checkpoint = check_directories(
        args.checkpoint
    )

    check_database()

    spark = build_spark_session(
        "05B-Live-Shopper-Activity"
    )

    query = None

    try:
        mode = (
            "available_now"
            if args.available_now
            else "continuous"
        )

        print(
            f"MODE={mode} "
            f"SPARK_VERSION={spark.version} "
            f"MASTER={spark.sparkContext.master} "
            f"LANDING_DIR={LANDING_DIR} "
            f"MAX_FILES={args.max_files} "
            f"LATE_MINUTES={args.late_minutes}",
            flush=True,
        )

        query = start_stream(
            spark,
            args,
            checkpoint,
        )

        query.awaitTermination()

        print(
            "STATUS=SUCCESS",
            flush=True,
        )

    except KeyboardInterrupt:
        print(
            "STOP_REQUESTED",
            flush=True,
        )

    finally:
        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    main()