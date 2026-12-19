"""Shared diagnostic transformations for shopper event profiling."""

from contextlib import contextmanager

from pyspark.sql import Window
from pyspark.sql import functions as F

from common.source_reader import (
    count_when,
    data_records,
    inspect_lines,
    missing,
    parse_records,
    read_files,
)


OUTCOMES = (
    "structural_exception",
    "missing_event_id",
    "conflicting_event_id",
    "exact_repeat",
    "invalid_event_time",
    "unknown_event_type",
    "missing_category",
    "scoreboard_candidate",
)


def normalise_event_type(column="event_type"):
    """Map source spellings to shopper activities."""

    value = F.lower(F.trim(F.col(column)))

    return (
        F.when(
            value.isin("view", "page_view", "product_view"),
            "view",
        )
        .when(
            value.isin("add_to_cart", "cart_add", "addtocart"),
            "add_to_cart",
        )
        .when(
            value.isin("purchase", "checkout"),
            "purchase",
        )
    )


def normalise_category(column="category"):
    """Standardise category spelling without changing product ownership."""

    value = F.lower(F.trim(F.col(column)))
    value = F.regexp_replace(value, r"\s*&\s*", " and ")
    value = F.regexp_replace(value, r"\s+", " ")

    return F.when(~missing(column), value)


def timestamp_format():
    """Identify the observed timestamp representation."""

    value = F.trim(F.col("event_time"))

    return (
        F.when(
            missing("event_time"),
            "missing",
        )
        .when(
            value.rlike(
                r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
            ),
            "standard_datetime",
        )
        .when(
            value.rlike(
                r"^\d{4}-\d{2}-\d{2}T"
                r"\d{2}:\d{2}:\d{2}"
                r"(Z|[+-]\d{2}:\d{2})$"
            ),
            "iso_datetime",
        )
        .when(
            value.rlike(r"^\d{13}$"),
            "epoch_milliseconds",
        )
        .when(
            value.rlike(
                r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"
            ),
            "day_first_datetime",
        )
        .otherwise("unrecognised")
    )


def parse_timestamp():
    """Parse supported timestamps safely using the session timezone."""

    value = F.trim(F.col("event_time"))
    kind = F.col("timestamp_format")

    return (
        F.when(
            kind == "standard_datetime",
            F.try_to_timestamp(
                value,
                F.lit("yyyy-MM-dd HH:mm:ss"),
            ),
        )
        .when(
            kind == "iso_datetime",
            F.try_to_timestamp(
                value,
                F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"),
            ),
        )
        .when(
            kind == "epoch_milliseconds",
            F.timestamp_millis(
                value.try_cast("long")
            ),
        )
        .when(
            kind == "day_first_datetime",
            F.try_to_timestamp(
                value,
                F.lit("dd/MM/yyyy HH:mm"),
            ),
        )
    )


def enrich_records(records):
    """Derive diagnostic values while preserving original source values."""

    price = F.trim(F.col("unit_price"))

    return (
        records
        .withColumn(
            "event_key",
            F.when(
                ~missing("event_id"),
                F.trim(F.col("event_id")),
            ),
        )
        .withColumn(
            "event_group",
            normalise_event_type(),
        )
        .withColumn(
            "category_group",
            normalise_category(),
        )
        .withColumn(
            "timestamp_format",
            timestamp_format(),
        )
        .withColumn(
            "event_ts",
            parse_timestamp(),
        )
        .withColumn(
            "quantity_value",
            F.trim(F.col("quantity")).try_cast("long"),
        )
        .withColumn(
            "product_id_value",
            F.trim(F.col("product_id")).try_cast("long"),
        )
        .withColumn(
            "currency_code",
            F.upper(F.trim(F.col("currency"))),
        )
        .withColumn(
            "price_value",
            F.when(
                price.rlike(r"^[+-]?\d+(?:\.\d{1,2})?$"),
                price.try_cast("decimal(20,2)"),
            ),
        )
        .withColumn(
            "price_ghs",
            F.when(
                F.col("currency_code") == "GHS",
                F.col("price_value"),
            )
            .when(
                F.col("currency_code") == "GHP",
                F.col("price_value") / F.lit(100),
            )
            .cast("decimal(20,4)"),
        )
        .withColumn(
            "financially_usable",
            F.coalesce(
                (F.col("quantity_value") > 0)
                & (F.col("price_ghs") > 0),
                F.lit(False),
            ),
        )
        .withColumn(
            "arrival_delay_seconds",
            (
                F.unix_millis("file_modified_at")
                - F.unix_millis("event_ts")
            ) / F.lit(1000),
        )
        .withColumn(
            "event_date",
            F.to_date("event_ts"),
        )
        .withColumn(
            "arrival_date",
            F.to_date("file_modified_at"),
        )
    )


def classify_records(records):
    """Produce mutually exclusive diagnostic outcomes."""

    complete = F.col("structure") == "expected_width"

    comparable = complete & F.col("event_key").isNotNull()

    comparison_key = F.struct(
        F.col("event_key").alias("event_id"),
        F.when(
            ~comparable,
            F.col("file_name"),
        ).alias("source_file"),
        F.when(
            ~comparable,
            F.col("line_number"),
        ).alias("source_line"),
    )

    by_event = Window.partitionBy("comparison_key")

    by_arrival = by_event.orderBy(
        "file_modified_at",
        "file_name",
        "line_number",
    )

    compared = (
        records
        .withColumn("comparison_key", comparison_key)
        .withColumn(
            "id_occurrences",
            F.count("*").over(by_event),
        )
        .withColumn(
            "conflicting_id",
            F.min("raw_line").over(by_event)
            != F.max("raw_line").over(by_event),
        )
        .withColumn(
            "occurrence",
            F.row_number().over(by_arrival),
        )
        .drop("comparison_key")
    )

    return compared.withColumn(
        "outcome",
        F.when(
            ~complete,
            "structural_exception",
        )
        .when(
            F.col("event_key").isNull(),
            "missing_event_id",
        )
        .when(
            F.col("conflicting_id"),
            "conflicting_event_id",
        )
        .when(
            F.col("occurrence") > 1,
            "exact_repeat",
        )
        .when(
            F.col("event_ts").isNull(),
            "invalid_event_time",
        )
        .when(
            F.col("event_group").isNull(),
            "unknown_event_type",
        )
        .when(
            F.col("category_group").isNull(),
            "missing_category",
        )
        .otherwise("scoreboard_candidate"),
    )


def reconcile_source(profile, source_rows):
    """Verify that every source record has exactly one outcome."""

    summary = profile.agg(
        F.count("*").alias("profiled_rows"),
        *[
            count_when(
                F.col("outcome") == outcome
            ).alias(outcome)
            for outcome in OUTCOMES
        ],
    )

    accounted = sum(
        (F.col(outcome) for outcome in OUTCOMES),
        F.lit(0),
    )

    reconciliation = (
        summary
        .withColumn(
            "source_rows",
            F.lit(source_rows),
        )
        .withColumn(
            "accounted_rows",
            accounted,
        )
        .withColumn(
            "unaccounted_rows",
            F.col("source_rows") - F.col("accounted_rows"),
        )
    )

    print("\nSOURCE RECONCILIATION")

    reconciliation.show(vertical=True, truncate=False)

    failed = (
        reconciliation
        .filter(
            (F.col("profiled_rows") != F.col("source_rows"))
            | (F.col("unaccounted_rows") != 0)
            | (F.col("source_rows") == 0)
        )
        .count()
    )

    if failed:
        raise RuntimeError("Source reconciliation failed")


def scoreboard_counts(data, category_column="category_group"):
    """Calculate provisional activity counts by category."""

    return (
        data
        .groupBy(category_column)
        .agg(
            count_when(
                F.col("event_group") == "view"
            ).alias("views"),
            count_when(
                F.col("event_group") == "add_to_cart"
            ).alias("cart_adds"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchases"),
            F.count("*").alias("total_events"),
        )
    )


@contextmanager
def cached_profile(spark):
    """Share a materialised diagnostic profile and release cached data."""

    files = read_files(spark)
    lines = inspect_lines(files)

    records = data_records(lines).persist()

    profile = None

    try:
        try:
            source_rows = records.count()

            if source_rows == 0:
                raise RuntimeError("No source data records found")

            print(f"SOURCE_DATA_ROWS={source_rows}")

            parsed = parse_records(records)
            enriched = enrich_records(parsed)

            profile = classify_records(enriched).persist()

            # Materialise the profile before releasing its cached input.
            profile.count()

        finally:
            records.unpersist(blocking=True)

        reconcile_source(profile, source_rows)

        yield profile

    finally:
        if profile is not None:
            profile.unpersist(blocking=True)