#!/usr/bin/env python3
"""Continuously ingest shopper events into PostgreSQL.

Spark reads completed CSV files from the landing directory.
Shared parsing and transformation functions prepare the records.

PostgreSQL applies each micro-batch in one transaction and maintains
the event history, quarantine, scoreboard and batch reconciliation.
"""

import argparse
import os
import sys
from datetime import timedelta
from pathlib import Path
from threading import Event
from uuid import UUID, uuid4

import psycopg

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common.event_profile import enrich_records
from common.source_reader import (
    FILE_SCHEMA,
    inspect_lines,
    parse_records,
)
from common.spark_session import build_spark_session


QUERY_NAME = "shopper_events"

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

COPY_SQL = (
    "COPY pg_temp.staging_events ("
    + ", ".join(COPY_COLUMNS)
    + ") FROM STDIN"
)


def positive_integer(value: str) -> int:
    """Reject invalid batch and timing settings."""

    number = int(value)

    if number <= 0:
        raise argparse.ArgumentTypeError(
            "Value must be greater than zero"
        )

    return number


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Stream shopper events into PostgreSQL."
    )

    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=os.environ.get("LANDING_DIR"),
        help="Directory containing incoming CSV files.",
    )

    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=os.environ.get("CHECKPOINT_DIR"),
        help="Root directory for persistent Spark checkpoints.",
    )

    parser.add_argument(
        "--file-pattern",
        default="events_*.csv",
        help="File pattern recognised as incoming shopper events.",
    )

    parser.add_argument(
        "--max-files",
        type=positive_integer,
        default=10,
        help="Maximum files admitted per micro-batch.",
    )

    parser.add_argument(
        "--trigger-seconds",
        type=positive_integer,
        default=3,
        help="Interval between streaming triggers.",
    )

    parser.add_argument(
        "--late-minutes",
        type=positive_integer,
        default=30,
        help="Arrival delay used to classify late events.",
    )

    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Validate existing files and roll back database writes.",
    )

    args = parser.parse_args()

    if args.landing_dir is None:
        parser.error("LANDING_DIR or --landing-dir is required")

    if args.checkpoint_dir is None:
        parser.error(
            "CHECKPOINT_DIR or --checkpoint-dir is required"
        )

    return args


def validate_directories(args):
    """Check the configured source and checkpoint locations."""

    landing = args.landing_dir.resolve()
    checkpoint = args.checkpoint_dir.resolve()

    if not landing.is_dir():
        raise FileNotFoundError(
            f"Landing directory does not exist: {landing}"
        )

    if not os.access(landing, os.R_OK | os.X_OK):
        raise PermissionError(
            f"Landing directory is not readable: {landing}"
        )

    if (
        landing == checkpoint
        or landing in checkpoint.parents
        or checkpoint in landing.parents
    ):
        raise ValueError(
            "Landing and checkpoint directories must be separate"
        )

    if not args.check_only:
        checkpoint.mkdir(
            parents=True,
            exist_ok=True,
        )

        if not os.access(checkpoint, os.W_OK | os.X_OK):
            raise PermissionError(
                f"Checkpoint directory is not writable: {checkpoint}"
            )

    return landing, checkpoint / QUERY_NAME


def connect_database():
    """Use the PostgreSQL settings supplied by the environment."""

    return psycopg.connect(
        connect_timeout=5,
        application_name=QUERY_NAME,
    )


def validate_writer():
    """Prevent ingestion through an administrative connection."""

    expected_user = os.environ.get("PGUSER")

    if not expected_user:
        raise RuntimeError("PGUSER is required")

    with connect_database() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute("""
                SELECT
                    current_user,
                    current_database(),
                    rolsuper,
                    rolcreatedb,
                    rolcreaterole,
                    rolreplication,
                    rolbypassrls,
                    has_schema_privilege(
                        current_user,
                        'streaming',
                        'CREATE'
                    ),
                    has_function_privilege(
                        current_user,
                        'streaming.prepare_batch()',
                        'EXECUTE'
                    ),
                    has_function_privilege(
                        current_user,
                        'streaming.apply_batch(uuid,bigint,bigint,interval)',
                        'EXECUTE'
                    ),
                    has_table_privilege(
                        current_user,
                        'streaming.raw_events',
                        'TRUNCATE'
                    )
                FROM pg_roles
                WHERE rolname = current_user
            """)

            result = cursor.fetchone()

            if result is None:
                raise RuntimeError(
                    "Unable to verify the database account"
                )

            (
                user,
                database,
                superuser,
                create_database,
                create_role,
                replication,
                bypass_rls,
                create_schema_objects,
                prepare_allowed,
                apply_allowed,
                truncate_allowed,
            ) = result

            if user != expected_user:
                raise RuntimeError(
                    "Unexpected database login"
                )

            if any((
                superuser,
                create_database,
                create_role,
                replication,
                bypass_rls,
                create_schema_objects,
                truncate_allowed,
            )):
                raise PermissionError(
                    "The streaming account has excessive privileges"
                )

            if not prepare_allowed or not apply_allowed:
                raise PermissionError(
                    "The account cannot execute the batch functions"
                )

            print(
                f"DATABASE={database} WRITER={user}",
                flush=True,
            )

            print("WRITER_CHECK=PASS", flush=True)


def prepare_files(batch: DataFrame) -> DataFrame:
    """Preserve file identity and arrival metadata before parsing."""

    return batch.select(
        F.regexp_extract(
            F.col("path"),
            r"([^/]+)$",
            1,
        ).alias("file_name"),

        F.col("modificationTime").alias("file_modified_at"),

        F.col("length").alias("file_bytes"),

        F.unhex(
            F.sha2(F.col("content"), 256)
        ).alias("source_content_hash"),

        F.decode(
            F.col("content"),
            "UTF-8",
        ).alias("content"),
    )


def validate_files(files: DataFrame):
    """Reject unreadable or incomplete file metadata."""

    invalid_files = files.where(
        F.col("file_name").isNull()
        | (F.length(F.col("file_name")) == 0)
        | F.col("file_modified_at").isNull()
        | F.col("source_content_hash").isNull()
        | F.col("content").isNull()
        | (F.col("file_bytes") <= 0)
        | (
            F.length(
                F.encode(F.col("content"), "UTF-8")
            ) != F.col("file_bytes")
        )
    )

    if not invalid_files.isEmpty():
        raise ValueError(
            "An input file is empty, incomplete or unreadable"
        )

    duplicate_names = (
        files.groupBy("file_name")
        .count()
        .where(F.col("count") > 1)
    )

    if not duplicate_names.isEmpty():
        raise ValueError(
            "Duplicate source filenames found in the batch"
        )


def prepare_source_records(files: DataFrame) -> DataFrame:
    """Remove recognised first-line headers and preserve data rows."""

    lines = inspect_lines(files)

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

    return lines.where(
        ~F.coalesce(
            recognised_header,
            F.lit(False),
        )
    )


def structural_issue():
    """Map source structure to the database quarantine reasons."""

    structure = F.col("structure")

    return (
        F.when(
            structure == "expected_width",
            F.lit(None).cast("string"),
        )
        .when(
            structure == "short_record",
            F.lit("SHORT_RECORD"),
        )
        .when(
            structure.isin(
                "extra_fields",
                "extra_field_record",
            ),
            F.lit("EXTRA_FIELDS"),
        )
        .when(
            structure == "invalid_quoting",
            F.lit("INVALID_QUOTING"),
        )
        .when(
            structure.isin(
                "embedded_header",
                "standard_header",
            ),
            F.lit("EMBEDDED_HEADER"),
        )
        .when(
            structure == "blank_line",
            F.lit("BLANK_LINE"),
        )
        .otherwise(
            F.lit("UNSUPPORTED_LAYOUT")
        )
    )


def transform_records(
    records: DataFrame,
    files: DataFrame,
) -> DataFrame:
    """Reuse the same parsing and normalisation used for profiling."""

    parsed = parse_records(records)
    enriched = enrich_records(parsed)

    metadata = files.select(
        "file_name",
        "source_content_hash",
        "file_modified_at",
    )

    enriched = enriched.drop(
        "source_content_hash",
        "file_modified_at",
    )

    prepared = (
        enriched
        .join(
            F.broadcast(metadata),
            on="file_name",
            how="left",
        )
        .withColumn(
            "structural_issue",
            structural_issue(),
        )
        .withColumn(
            "reason_detail",
            F.when(
                F.col("structural_issue").isNotNull(),
                F.concat_ws(
                    ", ",
                    F.concat(
                        F.lit("Observed fields: "),
                        F.col("field_count").cast("string"),
                    ),
                    F.concat(
                        F.lit("Expected fields: "),
                        F.col("expected_width").cast("string"),
                    ),
                    F.concat(
                        F.lit("Layout: "),
                        F.col("layout"),
                    ),
                ),
            ),
        )
    )

    return prepared.select(
        F.col("file_name").alias("source_file"),

        F.col("source_content_hash"),

        F.col("line_number")
        .cast("long")
        .alias("source_line"),

        F.col("file_modified_at").alias("landed_at"),

        F.col("raw_line"),

        F.col("event_key").alias("event_id"),

        F.col("event_ts"),

        F.col("session_id"),

        F.col("customer_id"),

        F.col("product_id_value").alias("product_id"),

        F.col("category").alias("category_raw"),

        F.col("category_group").alias("category"),

        F.col("event_type").alias("event_type_raw"),

        F.col("event_group").alias("event_type"),

        F.col("quantity_value").alias("quantity"),

        F.col("currency").alias("currency_raw"),

        F.col("price_ghs").alias("unit_price_ghs"),

        F.col("device"),

        F.col("city"),

        F.col("ab_variant"),

        F.col("structural_issue"),

        F.col("reason_detail"),
    )


def validate_transformation(
    transformed: DataFrame,
    expected_rows: int,
):
    """Check that transformation preserves every source occurrence."""

    actual_rows = transformed.count()

    if actual_rows != expected_rows:
        raise ValueError(
            "Transformation changed the source row count. "
            f"Expected {expected_rows}, received {actual_rows}"
        )

    invalid_metadata = transformed.where(
        F.col("source_file").isNull()
        | F.col("source_content_hash").isNull()
        | (F.length("source_content_hash") != 32)
        | F.col("source_line").isNull()
        | (F.col("source_line") <= 0)
        | F.col("landed_at").isNull()
        | F.col("raw_line").isNull()
    )

    if not invalid_metadata.isEmpty():
        raise ValueError(
            "Source metadata was lost during transformation"
        )

    duplicate_positions = (
        transformed
        .groupBy(
            "source_file",
            "source_line",
        )
        .count()
        .where(F.col("count") > 1)
    )

    if not duplicate_positions.isEmpty():
        raise ValueError(
            "A physical source row was produced more than once"
        )

    return actual_rows


def copy_records(
    cursor,
    transformed: DataFrame,
    expected_rows: int,
):
    """Transfer records incrementally through PostgreSQL COPY."""

    copied_rows = 0

    with cursor.copy(COPY_SQL) as copy:
        for row in transformed.toLocalIterator(
            prefetchPartitions=False
        ):
            copy.write_row(tuple(row))
            copied_rows += 1

    if copied_rows != expected_rows:
        raise RuntimeError(
            "Incomplete transfer to PostgreSQL. "
            f"Expected {expected_rows}, copied {copied_rows}"
        )


def verify_database_batch(
    cursor,
    query_id: UUID,
    batch_id: int,
    expected_rows: int,
):
    """Reconcile the stored batch before committing."""

    cursor.execute("""
        SELECT
            source_rows,
            new_events,
            duplicate_rows,
            conflicting_rows,
            quarantined_rows
        FROM streaming.processed_batches
        WHERE query_id = %s
          AND batch_id = %s
    """, (
        query_id,
        batch_id,
    ))

    result = cursor.fetchone()

    if result is None:
        raise RuntimeError(
            "Batch reconciliation was not recorded"
        )

    (
        source_rows,
        new_events,
        duplicates,
        conflicts,
        quarantined,
    ) = result

    accounted_rows = (
        new_events
        + duplicates
        + conflicts
        + quarantined
    )

    if source_rows != expected_rows:
        raise RuntimeError(
            "Database source count differs from the Spark count"
        )

    if accounted_rows != source_rows:
        raise RuntimeError(
            "Database reconciliation failed. "
            f"Source {source_rows}, accounted {accounted_rows}"
        )

    return {
        "source_rows": source_rows,
        "new_events": new_events,
        "duplicates": duplicates,
        "conflicts": conflicts,
        "quarantined": quarantined,
    }


def write_batch(
    transformed: DataFrame,
    query_id: UUID,
    batch_id: int,
    expected_rows: int,
    late_minutes: int,
    check_only: bool,
):
    """Apply and validate a complete batch in one transaction."""

    with connect_database() as connection:
        with connection.transaction(
            force_rollback=check_only
        ):
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT streaming.prepare_batch()"
                )

                copy_records(
                    cursor,
                    transformed,
                    expected_rows,
                )

                cursor.execute("""
                    SELECT streaming.apply_batch(
                        %s,
                        %s,
                        %s,
                        %s
                    )
                """, (
                    query_id,
                    batch_id,
                    expected_rows,
                    timedelta(minutes=late_minutes),
                ))

                applied = cursor.fetchone()[0]

                reconciliation = verify_database_batch(
                    cursor,
                    query_id,
                    batch_id,
                    expected_rows,
                )

        if check_only:
            with connection.cursor() as cursor:
                cursor.execute("""
                    SELECT EXISTS (
                        SELECT 1
                        FROM streaming.processed_batches
                        WHERE query_id = %s
                          AND batch_id = %s
                    )
                """, (
                    query_id,
                    batch_id,
                ))

                if cursor.fetchone()[0]:
                    raise RuntimeError(
                        "Validation batch was not rolled back"
                    )

    if check_only:
        outcome = "ROLLED_BACK"
    elif applied:
        outcome = "COMMITTED"
    else:
        outcome = "ALREADY_PROCESSED"

    print(
        f"BATCH={batch_id} "
        f"SOURCE_ROWS={reconciliation['source_rows']} "
        f"NEW_EVENTS={reconciliation['new_events']} "
        f"DUPLICATES={reconciliation['duplicates']} "
        f"CONFLICTS={reconciliation['conflicts']} "
        f"QUARANTINED={reconciliation['quarantined']} "
        f"OUTCOME={outcome}",
        flush=True,
    )


def process_batch(
    batch: DataFrame,
    batch_id: int,
    query_id: UUID,
    late_minutes: int,
    check_only: bool = False,
):
    """Validate, transform and store one micro-batch."""

    files = prepare_files(batch).persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:
        if files.isEmpty():
            if check_only:
                raise ValueError(
                    "No source files were found"
                )
            return

        validate_files(files)

        records = prepare_source_records(files).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        try:
            expected_rows = records.count()

            if expected_rows == 0:
                if check_only:
                    raise ValueError(
                        "No source records were found"
                    )

                print(
                    f"BATCH={batch_id} SOURCE_ROWS=0",
                    flush=True,
                )
                return

            transformed = transform_records(
                records,
                files,
            ).persist(
                StorageLevel.MEMORY_AND_DISK
            )

            try:
                validate_transformation(
                    transformed,
                    expected_rows,
                )

                write_batch(
                    transformed=transformed,
                    query_id=query_id,
                    batch_id=batch_id,
                    expected_rows=expected_rows,
                    late_minutes=late_minutes,
                    check_only=check_only,
                )

            finally:
                transformed.unpersist(blocking=True)

        finally:
            records.unpersist(blocking=True)

    finally:
        files.unpersist(blocking=True)


def validate_existing_files(
    spark,
    landing: Path,
    args,
):
    """Exercise the transformation and writer without retaining data."""

    files = (
        spark.read
        .format("binaryFile")
        .schema(FILE_SCHEMA)
        .option(
            "pathGlobFilter",
            args.file_pattern,
        )
        .load(str(landing))
    )

    process_batch(
        batch=files,
        batch_id=0,
        query_id=uuid4(),
        late_minutes=args.late_minutes,
        check_only=True,
    )

    print("DATA_VALIDATION=PASS", flush=True)
    print("TEST_ROLLBACK=PASS", flush=True)


def start_stream(
    spark,
    landing: Path,
    checkpoint: Path,
    args,
):
    """Start a persistent file streaming query."""

    source = (
        spark.readStream
        .format("binaryFile")
        .schema(FILE_SCHEMA)
        .option(
            "pathGlobFilter",
            args.file_pattern,
        )
        .option(
            "maxFilesPerTrigger",
            args.max_files,
        )
        .option(
            "latestFirst",
            "false",
        )
        .load(str(landing))
    )

    query_ready = Event()
    query_id = None

    def handle_batch(batch, batch_id):
        query_ready.wait()

        if query_id is None:
            raise RuntimeError(
                "Streaming query identity is unavailable"
            )

        process_batch(
            batch=batch,
            batch_id=batch_id,
            query_id=query_id,
            late_minutes=args.late_minutes,
        )

    query = (
        source.writeStream
        .queryName(QUERY_NAME)
        .outputMode("append")
        .option(
            "checkpointLocation",
            str(checkpoint),
        )
        .trigger(
            processingTime=f"{args.trigger_seconds} seconds"
        )
        .foreachBatch(handle_batch)
        .start()
    )

    try:
        query_id = UUID(str(query.id))
    finally:
        query_ready.set()

    print(
        f"QUERY_ID={query_id} "
        f"RUN_ID={query.runId}",
        flush=True,
    )

    print(
        f"TRIGGER_SECONDS={args.trigger_seconds} "
        f"MAX_FILES={args.max_files} "
        f"LATE_MINUTES={args.late_minutes}",
        flush=True,
    )

    print("STREAM_STARTED", flush=True)

    try:
        query.awaitTermination()

    except KeyboardInterrupt:
        print("STOP_REQUESTED", flush=True)

    finally:
        if query.isActive:
            query.stop()

        print("STREAM_STOPPED", flush=True)


def main():
    args = parse_arguments()

    landing, checkpoint = validate_directories(args)

    validate_writer()

    spark = build_spark_session(
        "05B-Live-Shopper-Activity"
    )

    try:
        if spark.conf.get("spark.sql.session.timeZone") != "UTC":
            raise RuntimeError(
                "The Spark session must use UTC"
            )

        if args.check_only:
            validate_existing_files(
                spark,
                landing,
                args,
            )
        else:
            start_stream(
                spark,
                landing,
                checkpoint,
                args,
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()