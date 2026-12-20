#!/usr/bin/env python3
"""Continuously ingest shopper events into PostgreSQL.

The application accepts completed CSV files or Kafka messages.

Both sources use the shared CSV parser, event transformations and
transactional PostgreSQL batch application.

Each source maintains a separate Spark checkpoint.
"""

import argparse
import os
import re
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
    FILE_PATTERN,
    FILE_SCHEMA,
    inspect_lines,
    parse_records,
)
from common.spark_session import build_spark_session


QUERY_NAME = "shopper_events"
KAFKA_QUERY_NAME = "shopper_events_kafka"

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
        "--source",
        choices=("folder", "kafka"),
        default="folder",
        help="Incoming event source.",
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
        default=FILE_PATTERN,
        help="Recognised incoming file pattern.",
    )

    parser.add_argument(
        "--max-files",
        type=positive_integer,
        default=10,
        help="Maximum files admitted per folder micro-batch.",
    )

    parser.add_argument(
        "--bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP"),
        help="Kafka bootstrap servers.",
    )

    parser.add_argument(
        "--topic",
        help="Kafka topic containing shopper events.",
    )

    parser.add_argument(
        "--max-offsets",
        type=positive_integer,
        help="Maximum Kafka offsets admitted per trigger.",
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
        help="Validate existing folder records and roll back writes.",
    )

    args = parser.parse_args()

    if args.checkpoint_dir is None:
        parser.error(
            "CHECKPOINT_DIR or --checkpoint-dir is required"
        )

    if args.source == "folder":

        if args.landing_dir is None:
            parser.error(
                "LANDING_DIR or --landing-dir is required"
            )

        if args.topic or args.max_offsets is not None:
            parser.error(
                "--topic and --max-offsets require --source kafka"
            )

    else:

        if not args.bootstrap or not args.bootstrap.strip():
            parser.error(
                "KAFKA_BOOTSTRAP or --bootstrap is required"
            )

        if not args.topic:
            parser.error(
                "--topic is required for Kafka ingestion"
            )

        if (
            not re.fullmatch(
                r"[A-Za-z0-9._-]{1,249}",
                args.topic,
            )
            or args.topic in (".", "..")
        ):
            parser.error("Invalid Kafka topic name")

        if args.check_only:
            parser.error(
                "--check-only is available for folder ingestion"
            )

    return args


def validate_directories(args):
    """Keep folder and Kafka processing state separate."""

    checkpoint_root = args.checkpoint_dir.resolve()

    landing = (
        args.landing_dir.resolve()
        if args.landing_dir is not None
        else None
    )

    if args.source == "folder":

        if not landing.is_dir():
            raise FileNotFoundError(
                f"Landing directory does not exist: {landing}"
            )

        if not os.access(landing, os.R_OK | os.X_OK):
            raise PermissionError(
                f"Landing directory is not readable: {landing}"
            )

        checkpoint = checkpoint_root / QUERY_NAME

    else:
        checkpoint = (
            checkpoint_root
            / KAFKA_QUERY_NAME
            / args.topic
        )

    if landing is not None and (
        landing == checkpoint_root
        or landing in checkpoint_root.parents
        or checkpoint_root in landing.parents
    ):
        raise ValueError(
            "Landing and checkpoint directories must be separate"
        )

    if not args.check_only:

        checkpoint_root.mkdir(
            parents=True,
            exist_ok=True,
        )

        if not os.access(
            checkpoint_root,
            os.W_OK | os.X_OK,
        ):
            raise PermissionError(
                f"Checkpoint directory is not writable: "
                f"{checkpoint_root}"
            )

        if checkpoint.resolve() != checkpoint:
            raise ValueError(
                "Checkpoint path contains an unexpected link"
            )

    return landing, checkpoint


def connect_database():
    """Read PostgreSQL connection settings from the environment."""

    return psycopg.connect(
        connect_timeout=5,
        application_name=QUERY_NAME,
    )


def validate_writer():
    """Prevent ingestion through an administrative connection."""

    expected_user = os.environ.get("PGUSER")
    expected_database = os.environ.get("PGDATABASE")

    if not expected_user or not expected_database:
        raise RuntimeError(
            "PGUSER and PGDATABASE are required"
        )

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

            if database != expected_database:
                raise RuntimeError(
                    "Unexpected database connection"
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
    """Preserve file identity and arrival metadata."""

    return batch.select(
        F.regexp_extract(
            F.col("path"),
            r"([^/]+)$",
            1,
        ).alias("file_name"),

        F.col("modificationTime").alias(
            "file_modified_at"
        ),

        F.col("length").alias("file_bytes"),

        F.unhex(
            F.sha2(F.col("content"), 256)
        ).alias("source_content_hash"),

        F.decode(
            F.col("content"),
            "UTF-8",
        ).alias("content"),
    )


def prepare_messages(batch: DataFrame) -> DataFrame:
    """Adapt one Kafka message to one shared source record.

    Physical delivery identity uses topic, partition and offset.

    The original batch header and raw payload provide a repeatable
    quarantine identity when the generator re-uploads a message.
    """

    batch_headers = F.filter(
        F.col("headers"),
        lambda header: header["key"] == "batch_file",
    )

    original_file = F.decode(
        F.try_element_at(
            batch_headers,
            F.lit(1),
        )["value"],
        "UTF-8",
    )

    messages = (
        batch
        .withColumn(
            "original_file",
            original_file,
        )
        .withColumn(
            "decoded_value",
            F.decode(
                F.col("value"),
                "UTF-8",
            ),
        )
    )

    invalid = messages.where(
        F.col("topic").isNull()
        | F.col("partition").isNull()
        | (F.col("partition") < 0)
        | F.col("offset").isNull()
        | (F.col("offset") < 0)
        | F.col("timestamp").isNull()
        | F.col("value").isNull()
        | F.col("original_file").isNull()
        | (F.trim("original_file") == "")
        | (F.size(batch_headers) != 1)
        | (
            F.encode(
                F.col("decoded_value"),
                "UTF-8",
            ) != F.col("value")
        )
    )

    if not invalid.isEmpty():
        raise ValueError(
            "Kafka message metadata or encoding is invalid"
        )

    delivery_name = F.concat_ws(
        "/",
        F.col("topic"),
        F.col("partition").cast("string"),
        F.col("offset").cast("string"),
        F.col("original_file"),
    )

    replay_identity = F.to_json(
        F.struct(
            F.col("original_file").alias("batch_file"),
            F.col("decoded_value").alias("raw_line"),
        )
    )

    return messages.select(
        delivery_name.alias("file_name"),

        F.col("timestamp").alias("file_modified_at"),

        F.length("value").alias("file_bytes"),

        F.unhex(
            F.sha2(replay_identity, 256)
        ).alias("source_content_hash"),

        F.col("decoded_value").alias("content"),
    )


def validate_files(files: DataFrame):
    """Reject unreadable or incomplete file metadata."""

    invalid_files = files.where(
        F.col("file_name").isNull()
        | (F.length("file_name") == 0)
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
        files
        .groupBy("file_name")
        .count()
        .where(F.col("count") > 1)
    )

    if not duplicate_names.isEmpty():
        raise ValueError(
            "Duplicate source filenames found in the batch"
        )


def prepare_source_records(
    files: DataFrame,
    source: str,
) -> DataFrame:
    """Inspect records and remove recognised file headers."""

    if source == "kafka":

        # The generator publishes one CSV record per message.
        # Blank messages must reach quarantine instead of being
        # removed by the shared empty-file filter.

        prepared = (
            files
            .withColumn(
                "file_bytes",
                F.greatest(
                    F.col("file_bytes"),
                    F.lit(1),
                ),
            )
            .withColumn(
                "content",
                F.regexp_replace(
                    F.col("content"),
                    r"[\r\n]",
                    " ",
                ),
            )
        )

        lines = inspect_lines(prepared)

        # Kafka does not publish a CSV header. A header-shaped
        # message is an unexpected data record and is quarantined.

        original = files.select(
            "file_name",
            F.col("content").alias("original_line"),
        )

        return (
            lines
            .join(
                original,
                on="file_name",
                how="inner",
            )
            .withColumn(
                "structure",
                F.when(
                    F.col("original_line").rlike(r"[\r\n]"),
                    F.lit("invalid_quoting"),
                )
                .when(
                    F.col("structure").isin(
                        "standard_header",
                        "different_header",
                        "embedded_header",
                    ),
                    F.lit("embedded_header"),
                )
                .otherwise(F.col("structure")),
            )
            .withColumn(
                "raw_line",
                F.col("original_line"),
            )
            .drop("original_line")
        )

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
    """Map source structure to database quarantine reasons."""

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
    """Reuse shared parsing and event normalisation."""

    parsed = parse_records(records)
    enriched = enrich_records(parsed)

    metadata = files.select(
        "file_name",
        "source_content_hash",
    )

    prepared = (
        enriched
        .join(
            metadata,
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
        F.col("line_number").cast("long").alias("source_line"),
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
    """Confirm every source occurrence survived transformation."""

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
    """Apply and validate a batch in one transaction."""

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
    source: str = "folder",
    check_only: bool = False,
):
    """Validate, transform and store one micro-batch."""

    if source == "kafka":
        prepared = prepare_messages(batch)
    else:
        prepared = prepare_files(batch)

    files = prepared.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    try:
        if files.isEmpty():

            if check_only:
                raise ValueError(
                    "No source files were found"
                )

            return

        if source == "folder":
            validate_files(files)

        records = prepare_source_records(
            files,
            source,
        ).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        try:
            expected_rows = records.count()

            if source == "kafka":

                message_count = files.count()

                if message_count != expected_rows:
                    raise ValueError(
                        "Kafka messages and parsed records differ. "
                        f"Messages {message_count}, "
                        f"records {expected_rows}"
                    )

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
    """Validate existing folder records without retaining writes."""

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
        source="folder",
        check_only=True,
    )

    print("DATA_VALIDATION=PASS", flush=True)
    print("TEST_ROLLBACK=PASS", flush=True)


def build_stream_source(
    spark,
    landing,
    args,
):
    """Select the input adapter while retaining shared processing."""

    if args.source == "kafka":

        reader = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                args.bootstrap,
            )
            .option(
                "subscribe",
                args.topic,
            )
            .option(
                "startingOffsets",
                "earliest",
            )
            .option(
                "includeHeaders",
                "true",
            )
            .option(
                "failOnDataLoss",
                "true",
            )
        )

        if args.max_offsets is not None:
            reader = reader.option(
                "maxOffsetsPerTrigger",
                args.max_offsets,
            )

        return reader.load()

    return (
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


def start_stream(
    spark,
    landing,
    checkpoint: Path,
    args,
):
    """Start a persistent streaming query."""

    source = build_stream_source(
        spark,
        landing,
        args,
    )

    query_name = (
        KAFKA_QUERY_NAME
        if args.source == "kafka"
        else QUERY_NAME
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
            source=args.source,
        )

    query = (
        source.writeStream
        .queryName(query_name)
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
        f"SOURCE={args.source} "
        f"TRIGGER_SECONDS={args.trigger_seconds} "
        f"LATE_MINUTES={args.late_minutes}",
        flush=True,
    )

    if args.source == "kafka":

        print(
            f"TOPIC={args.topic} "
            f"MAX_OFFSETS={args.max_offsets or 'unlimited'}",
            flush=True,
        )

    else:

        print(
            f"MAX_FILES={args.max_files}",
            flush=True,
        )

    print(
        f"CHECKPOINT={checkpoint}",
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
        if spark.conf.get(
            "spark.sql.session.timeZone"
        ) != "UTC":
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