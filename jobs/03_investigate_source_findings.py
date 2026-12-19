#!/usr/bin/env python3
"""Investigate shopper feed findings before production policy decisions."""

import argparse
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session

from common.source_reader import (
    ALL_COLUMNS,
    CSV_OPTIONS,
    CSV_SCHEMA,
    count_when,
    missing,
)

from common.event_profile import (
    cached_profile,
    normalise_category,
    normalise_event_type,
    scoreboard_counts,
)

from event_generator import Feed


CATALOGUE_SCHEMA = StructType([
    StructField("catalogue_id", LongType(), False),
    StructField("catalogue_category", StringType(), False),
    StructField("catalogue_price", DecimalType(20, 2), False),
])


def arguments():
    parser = argparse.ArgumentParser(
        description="Investigate shopper source data findings."
    )

    parser.add_argument(
        "--cohort",
        required=True,
        help="Assigned generator cohort.",
    )

    parser.add_argument(
        "--threshold-seconds",
        type=int,
        nargs="+",
        required=True,
        help="Positive event-age thresholds to compare.",
    )

    args = parser.parse_args()

    if not args.cohort.strip():
        parser.error("A cohort is required")

    if any(value <= 0 for value in args.threshold_seconds):
        parser.error("Thresholds must be positive")

    args.threshold_seconds = sorted(set(args.threshold_seconds))

    return args


def reference_catalogue(spark, cohort):
    """Reconstruct the supplied simulator catalogue for diagnosis only."""

    with TemporaryDirectory() as directory:
        feed = Feed(
            cohort,
            Path(directory),
            False,
        )

        products = [
            (
                int(product["product_id"]),
                product["category"],
                Decimal(str(product["price"])),
            )
            for product in feed.products
        ]

    if not products:
        raise RuntimeError("Reference catalogue is empty")

    catalogue = spark.createDataFrame(
        products,
        schema=CATALOGUE_SCHEMA,
    )

    duplicate_ids = (
        catalogue
        .groupBy("catalogue_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_ids:
        raise RuntimeError(
            "Reference catalogue contains duplicate product identifiers"
        )

    return catalogue.withColumn(
        "catalogue_group",
        normalise_category("catalogue_category"),
    )


def attach_catalogue(candidates, catalogue):
    """Compare reported products and categories with the reference."""

    joined = candidates.join(
        F.broadcast(catalogue),
        candidates.product_id_value == catalogue.catalogue_id,
        "left",
    )

    return (
        joined
        .withColumn(
            "product_status",
            F.when(
                missing("product_id"),
                "missing_product",
            )
            .when(
                F.col("product_id_value").isNull(),
                "invalid_product",
            )
            .when(
                F.col("catalogue_id").isNull(),
                "unknown_product",
            )
            .when(
                F.col("category_group") != F.col("catalogue_group"),
                "category_disagreement",
            )
            .otherwise("catalogue_match"),
        )
        .withColumn(
            "reference_category",
            F.coalesce(
                F.col("catalogue_group"),
                F.col("category_group"),
            ),
        )
    )


def investigate_products(checked):
    print("\nA1. PRODUCT AND CATEGORY STATUS")

    (
        checked
        .groupBy("product_status")
        .agg(
            F.count("*").alias("events"),
            F.countDistinct(
                "product_id_value"
            ).alias("distinct_product_ids"),
            count_when(
                F.col("event_group") == "view"
            ).alias("views"),
            count_when(
                F.col("event_group") == "add_to_cart"
            ).alias("cart_adds"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchases"),
        )
        .orderBy("product_status")
        .show(truncate=False)
    )

    print("\nA2. UNKNOWN PRODUCT IDENTIFIERS")

    (
        checked
        .filter(
            F.col("product_status").isin(
                "unknown_product",
                "invalid_product",
            )
        )
        .groupBy("product_id", "category_group", "event_group")
        .count()
        .orderBy("product_id")
        .show(30, truncate=False)
    )

    print("\nA3. CATEGORY DISAGREEMENTS")

    disagreements = checked.filter(
        F.col("product_status") == "category_disagreement"
    )

    (
        disagreements
        .groupBy(
            "category_group",
            "catalogue_group",
            "event_group",
        )
        .count()
        .orderBy(F.desc("count"))
        .show(50, truncate=False)
    )

    print("\nA4. PRODUCTS WITH CATEGORY DISAGREEMENTS")

    disagreements.agg(
        F.count("*").alias("affected_events"),
        F.countDistinct(
            "product_id_value"
        ).alias("affected_products"),
        count_when(
            F.col("event_group") == "purchase"
        ).alias("affected_purchases"),
    ).show(vertical=True, truncate=False)

    print("\nA5. REPORTED AND REFERENCE SCOREBOARD")

    reported = (
        scoreboard_counts(checked)
        .select(
            F.col("category_group").alias("category"),
            F.col("views").alias("reported_views"),
            F.col("cart_adds").alias("reported_cart_adds"),
            F.col("purchases").alias("reported_purchases"),
        )
    )

    reference = (
        scoreboard_counts(checked, "reference_category")
        .select(
            F.col("reference_category").alias("category"),
            F.col("views").alias("reference_views"),
            F.col("cart_adds").alias("reference_cart_adds"),
            F.col("purchases").alias("reference_purchases"),
        )
    )

    comparison = (
        reported
        .join(reference, "category", "full")
        .fillna(0)
        .withColumn(
            "view_change",
            F.col("reference_views") - F.col("reported_views"),
        )
        .withColumn(
            "cart_change",
            F.col("reference_cart_adds")
            - F.col("reported_cart_adds"),
        )
        .withColumn(
            "purchase_change",
            F.col("reference_purchases")
            - F.col("reported_purchases"),
        )
    )

    comparison.orderBy("category").show(50, truncate=False)

    totals = comparison.agg(
        F.sum("view_change").alias("net_view_change"),
        F.sum("cart_change").alias("net_cart_change"),
        F.sum("purchase_change").alias("net_purchase_change"),
    )

    print("\nA6. GLOBAL SCOREBOARD RECONCILIATION")

    totals.show(truncate=False)

    failed = (
        totals
        .filter(
            (F.col("net_view_change") != 0)
            | (F.col("net_cart_change") != 0)
            | (F.col("net_purchase_change") != 0)
        )
        .count()
    )

    if failed:
        raise RuntimeError(
            "Category comparison changed global activity totals"
        )


def investigate_conflicts(complete):
    print("\nB1. SAME-FILE AND CROSS-FILE DUPLICATES")

    repeated = complete.filter(
        (F.col("id_occurrences") > 1)
        & F.col("event_key").isNotNull()
    )

    groups = (
        repeated
        .groupBy("event_key")
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("file_name").alias("files"),
            F.countDistinct("raw_line").alias("payloads"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .withColumn(
            "duplicate_type",
            F.when(
                F.col("payloads") > 1,
                "conflicting",
            ).otherwise("identical"),
        )
        .withColumn(
            "location",
            F.when(
                F.col("files") > 1,
                "cross_file",
            ).otherwise("same_file"),
        )
    )

    (
        groups
        .groupBy("duplicate_type", "location")
        .agg(
            F.count("*").alias("event_ids"),
            F.sum("rows").alias("affected_rows"),
            F.sum("purchase_rows").alias("purchase_rows"),
        )
        .orderBy("duplicate_type", "location")
        .show(truncate=False)
    )

    conflicts = complete.filter(
        F.col("conflicting_id")
        & F.col("event_key").isNotNull()
    )

    print("\nB2. FIELDS THAT DIFFER WITHIN CONFLICTING IDS")

    payload_columns = [
        column
        for column in ALL_COLUMNS
        if column != "event_id"
    ]

    # The struct preserves the distinction between missing and
    # populated attributes during the distinct-value comparison.
    differences = (
        conflicts
        .groupBy("event_key")
        .agg(
            *[
                F.countDistinct(
                    F.struct(
                        F.col(column).isNull().alias("is_null"),
                        F.col(column).alias("value"),
                    )
                ).alias(column)
                for column in payload_columns
            ]
        )
    )

    differences.agg(
        *[
            count_when(
                F.col(column) > 1
            ).alias(column)
            for column in payload_columns
        ]
    ).show(vertical=True, truncate=False)

    print("\nB3. CONFLICTING PURCHASE IDENTIFIERS")

    purchase_ids = (
        conflicts
        .filter(F.col("event_group") == "purchase")
        .select("event_key")
        .distinct()
    )

    (
        conflicts
        .join(purchase_ids, "event_key", "inner")
        .select(
            "event_key",
            "file_name",
            "line_number",
            "event_group",
            "category_group",
            "event_time",
            "quantity",
            "unit_price",
            "currency",
        )
        .orderBy(
            "event_key",
            "file_name",
            "line_number",
        )
        .show(30, truncate=False)
    )

    print("\nB4. EFFECT OF KEEPING THE FIRST OR LAST CONFLICT")

    ordered = Window.partitionBy("event_key").orderBy(
        "file_modified_at",
        "file_name",
        "line_number",
    )

    reverse_ordered = Window.partitionBy("event_key").orderBy(
        F.desc("file_modified_at"),
        F.desc("file_name"),
        F.desc("line_number"),
    )

    ranked = (
        conflicts
        .withColumn(
            "first_position",
            F.row_number().over(ordered),
        )
        .withColumn(
            "last_position",
            F.row_number().over(reverse_ordered),
        )
    )

    (
        ranked
        .groupBy("event_group")
        .agg(
            count_when(
                F.col("first_position") == 1
            ).alias("keep_first"),
            count_when(
                F.col("last_position") == 1
            ).alias("keep_last"),
        )
        .orderBy("event_group")
        .show(truncate=False)
    )


def investigate_finance(complete, checked):
    print("\nC1. PRICE EXCEPTION CLASSIFICATION")

    price = F.trim(F.col("unit_price"))

    price_status = (
        F.when(
            missing("unit_price"),
            "missing",
        )
        .when(
            F.lower(price).isin("null", "n/a"),
            "missing_marker",
        )
        .when(
            price.rlike(
                r"^\d{1,3}(?:,\d{3})+(?:\.\d{1,2})?$"
            ),
            "thousands_separator",
        )
        .when(
            price.rlike(
                r"(?i)^GHS\s+\d+(?:\.\d{1,2})?$"
            ),
            "currency_prefix",
        )
        .when(
            F.col("price_value").isNull(),
            "unrecognised",
        )
        .when(
            F.col("price_value") <= 0,
            "non_positive",
        )
        .otherwise("numeric")
    )

    (
        complete
        .withColumn("price_status", price_status)
        .groupBy("price_status")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .orderBy("price_status")
        .show(truncate=False)
    )

    print("\nC2. OVERLAPPING QUANTITY AND PRICE EXCEPTIONS")

    invalid_quantity = (
        F.col("quantity_value").isNull()
        | (F.col("quantity_value") <= 0)
    )

    invalid_price = (
        F.col("price_value").isNull()
        | (F.col("price_value") <= 0)
    )

    complete.agg(
        count_when(
            invalid_quantity
        ).alias("invalid_quantity"),
        count_when(
            invalid_price
        ).alias("invalid_price"),
        count_when(
            invalid_quantity & invalid_price
        ).alias("both_invalid"),
        count_when(
            invalid_quantity | invalid_price
        ).alias("distinct_affected_rows"),
    ).show(vertical=True, truncate=False)

    print("\nC3. FORMATTED PRICES AGAINST THE REFERENCE CATALOGUE")

    formatted = (
        checked
        .withColumn("price_status", price_status)
        .filter(
            F.col("price_status").isin(
                "currency_prefix",
                "thousands_separator",
            )
        )
        .withColumn(
            "formatted_amount",
            F.regexp_replace(
                F.regexp_replace(
                    price,
                    r"(?i)^GHS\s+",
                    "",
                ),
                ",",
                "",
            ).try_cast("decimal(20,2)"),
        )
        .withColumn(
            "formatted_price_ghs",
            F.when(
                F.col("currency_code") == "GHS",
                F.col("formatted_amount"),
            )
            .when(
                (F.col("currency_code") == "GHP")
                & (F.col("price_status") != "currency_prefix"),
                F.col("formatted_amount") / F.lit(100),
            )
            .cast("decimal(20,4)"),
        )
        .withColumn(
            "catalogue_comparison",
            F.when(
                F.col("catalogue_price").isNull(),
                "no_reference",
            )
            .when(
                F.col("formatted_price_ghs").isNull(),
                "ambiguous_currency",
            )
            .when(
                F.col("formatted_price_ghs")
                == F.col("catalogue_price"),
                "matches_reference",
            )
            .otherwise("differs_from_reference"),
        )
    )

    (
        formatted
        .groupBy("price_status", "catalogue_comparison")
        .count()
        .orderBy("price_status", "catalogue_comparison")
        .show(truncate=False)
    )

    print("\nC4. PURCHASE EXCEPTIONS")

    purchases = checked.filter(
        F.col("event_group") == "purchase"
    )

    (
        purchases
        .filter(
            ~F.col("financially_usable")
            | (F.col("product_status") != "catalogue_match")
            | (F.col("currency_code") == "GHP")
        )
        .select(
            "event_key",
            "event_date",
            "product_id",
            "product_status",
            "quantity",
            "unit_price",
            "currency",
            "price_ghs",
            "catalogue_price",
            "financially_usable",
        )
        .orderBy("event_date", "event_key")
        .show(30, truncate=False)
    )

    print("\nC5. PESEWA CONVERSION EXPOSURE")

    pesewas = (
        purchases
        .filter(
            (F.col("currency_code") == "GHP")
            & F.col("financially_usable")
        )
        .withColumn(
            "unconverted_amount",
            F.col("quantity_value") * F.col("price_value"),
        )
        .withColumn(
            "converted_amount",
            F.col("quantity_value") * F.col("price_ghs"),
        )
        .withColumn(
            "overstatement_ghs",
            F.col("unconverted_amount")
            - F.col("converted_amount"),
        )
    )

    pesewas.agg(
        F.count("*").alias("purchase_events"),
        F.sum("unconverted_amount").alias("if_read_as_cedis"),
        F.sum("converted_amount").alias("converted_ghs"),
        F.sum("overstatement_ghs").alias("overstatement_ghs"),
    ).show(vertical=True, truncate=False)

    print("\nC6. PURCHASE COUNTS AND USABLE AMOUNTS BY EVENT DATE")

    (
        purchases
        .groupBy("event_date")
        .agg(
            F.count("*").alias("purchase_events"),
            count_when(
                F.col("financially_usable")
            ).alias("usable_amounts"),
            count_when(
                ~F.col("financially_usable")
            ).alias("unusable_amounts"),
            F.sum(
                F.when(
                    F.col("financially_usable"),
                    F.col("quantity_value") * F.col("price_ghs"),
                )
            ).alias("source_amount_ghs"),
        )
        .orderBy("event_date")
        .show(50, truncate=False)
    )


def investigate_timestamps(complete, candidates, thresholds):
    print("\nD1. INVALID TIMESTAMPS BY RECONCILIATION OUTCOME")

    (
        complete
        .filter(F.col("event_ts").isNull())
        .groupBy("outcome")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .orderBy("outcome")
        .show(truncate=False)
    )

    print("\nD2. FUTURE-DATED RECORDS")

    (
        complete
        .filter(F.col("arrival_delay_seconds") < 0)
        .select(
            "file_name",
            "line_number",
            "event_time",
            "timestamp_format",
            "event_ts",
            "file_modified_at",
            "arrival_delay_seconds",
            "outcome",
        )
        .orderBy("arrival_delay_seconds")
        .show(20, truncate=False)
    )

    print("\nD3. CANDIDATE EVENT AGE STATISTICS")

    age = F.col("arrival_delay_seconds")

    candidates.agg(
        F.count("*").alias("candidate_events"),
        F.round(F.min(age), 3).alias("minimum_seconds"),
        F.round(
            F.percentile_approx(age, 0.50), 3
        ).alias("median_seconds"),
        F.round(
            F.percentile_approx(age, 0.95), 3
        ).alias("p95_seconds"),
        F.round(
            F.percentile_approx(age, 0.99), 3
        ).alias("p99_seconds"),
        F.round(F.max(age), 3).alias("maximum_seconds"),
    ).show(vertical=True, truncate=False)

    print("\nD4. LATENESS THRESHOLD COMPARISON")

    threshold_values = F.array(
        *[F.lit(value) for value in thresholds]
    )

    comparisons = candidates.withColumn(
        "threshold_seconds",
        F.explode(threshold_values),
    )

    late = age > F.col("threshold_seconds")

    (
        comparisons
        .groupBy("threshold_seconds")
        .agg(
            F.count("*").alias("candidate_events"),
            count_when(late).alias("late_events"),
            count_when(
                late & (F.col("event_group") == "view")
            ).alias("late_views"),
            count_when(
                late & (F.col("event_group") == "add_to_cart")
            ).alias("late_cart_adds"),
            count_when(
                late & (F.col("event_group") == "purchase")
            ).alias("late_purchases"),
            F.round(
                F.avg(
                    F.when(late, 100.0).otherwise(0.0)
                ),
                3,
            ).alias("late_percentage"),
        )
        .orderBy("threshold_seconds")
        .show(len(thresholds), truncate=False)
    )

    print("\nD5. LATE PURCHASES BY CATEGORY")

    (
        comparisons
        .filter(
            late & (F.col("event_group") == "purchase")
        )
        .groupBy("threshold_seconds", "category_group")
        .count()
        .orderBy("threshold_seconds", "category_group")
        .show(50, truncate=False)
    )

    print("\nD6. BUSINESS-DAY BOUNDARY EXPOSURE")

    (
        candidates
        .filter(F.col("event_date") != F.col("arrival_date"))
        .groupBy("event_date", "arrival_date")
        .agg(
            F.count("*").alias("events"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchases"),
        )
        .orderBy("event_date", "arrival_date")
        .show(50, truncate=False)
    )


def investigate_structure(profile):
    print("\nE1. SOURCE LAYOUTS")

    (
        profile
        .groupBy("layout", "structure", "field_count")
        .agg(
            F.count("*").alias("records"),
            F.countDistinct("file_name").alias("files"),
        )
        .orderBy("layout", "structure", "field_count")
        .show(50, truncate=False)
    )

    short = profile.filter(
        F.col("structure") == "short_record"
    )

    # Recover observable fields for investigation only.
    # These records remain classified as structural exceptions.
    recovered = (
        short
        .withColumn(
            "partial",
            F.from_csv(
                F.col("raw_line"),
                CSV_SCHEMA,
                CSV_OPTIONS,
            ),
        )
        .withColumn(
            "observed_type",
            F.col("partial.event_type"),
        )
        .withColumn(
            "observed_activity",
            normalise_event_type("observed_type"),
        )
    )

    print("\nE2. OBSERVABLE ACTIVITY IN TRUNCATED RECORDS")

    (
        recovered
        .groupBy(
            "field_count",
            "observed_activity",
        )
        .count()
        .orderBy("field_count", "observed_activity")
        .show(30, truncate=False)
    )

    print("\nE3. TRUNCATED RECORD PURCHASE EXPOSURE")

    recovered.agg(
        F.count("*").alias("short_records"),
        count_when(
            F.col("observed_activity") == "view"
        ).alias("identifiable_views"),
        count_when(
            F.col("observed_activity") == "add_to_cart"
        ).alias("identifiable_cart_adds"),
        count_when(
            F.col("observed_activity") == "purchase"
        ).alias("identifiable_purchases"),
        count_when(
            F.col("observed_activity").isNull()
        ).alias("unclassifiable_activity"),
    ).show(vertical=True, truncate=False)

    print("\nE4. VALID QUOTED COMMA RECORDS")

    complete = profile.filter(
        F.col("structure") == "expected_width"
    )

    quoted = complete.filter(
        F.col("raw_line").rlike(r'"[^"]*,[^"]*"')
    )

    quoted.agg(
        F.count("*").alias("quoted_comma_records"),
        count_when(
            F.col("city").contains(",")
        ).alias("city_contains_comma"),
        count_when(
            F.col("unit_price").contains(",")
        ).alias("price_contains_comma"),
    ).show(vertical=True, truncate=False)

    print("\nE5. OPTIONAL ATTRIBUTE COVERAGE")

    (
        complete
        .groupBy("layout")
        .agg(
            F.count("*").alias("records"),
            count_when(
                ~missing("ab_variant")
            ).alias("populated_ab_variant"),
        )
        .orderBy("layout")
        .show(truncate=False)
    )


def run_investigation(spark, args):
    catalogue = reference_catalogue(spark, args.cohort)

    print(f"COHORT={args.cohort}")
    print(f"REFERENCE_PRODUCTS={catalogue.count()}")

    with cached_profile(spark) as profile:
        complete = profile.filter(
            F.col("structure") == "expected_width"
        )

        candidates = profile.filter(
            F.col("outcome") == "scoreboard_candidate"
        )

        candidate_count = candidates.count()

        if candidate_count == 0:
            raise RuntimeError(
                "No scoreboard candidates available for investigation"
            )

        checked = attach_catalogue(
            candidates,
            catalogue,
        ).persist()

        try:
            checked_count = checked.count()

            if checked_count != candidate_count:
                raise RuntimeError(
                    "Catalogue comparison changed the candidate row count"
                )

            print(f"CANDIDATE_EVENTS={candidate_count}")

            investigate_products(checked)
            investigate_conflicts(complete)
            investigate_finance(complete, checked)
            investigate_timestamps(
                complete,
                candidates,
                args.threshold_seconds,
            )
            investigate_structure(profile)

        finally:
            checked.unpersist(blocking=True)

    print("\nRECONCILIATION=PASS")
    print("STATUS=SUCCESS")


def main():
    args = arguments()

    spark = build_spark_session(
        "05B-Investigate-Source-Findings"
    )

    try:
        run_investigation(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()