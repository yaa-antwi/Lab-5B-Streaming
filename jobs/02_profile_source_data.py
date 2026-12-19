#!/usr/bin/env python3
"""Profile shopper data quality and provisional scoreboard totals."""

import sys
from pathlib import Path

from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session

from common.source_reader import (
    ALL_COLUMNS,
    count_when,
    missing,
)

from common.event_profile import (
    cached_profile,
    scoreboard_counts,
)


def show_missing_values(complete):
    print("\nMISSING SOURCE VALUES")

    complete.agg(
        *[
            count_when(missing(column)).alias(column)
            for column in ALL_COLUMNS
        ]
    ).show(vertical=True, truncate=False)

    print("\nMISSING IDENTIFIERS BY EVENT TYPE")

    (
        complete
        .groupBy("event_group")
        .agg(
            F.count("*").alias("records"),
            count_when(
                missing("event_id")
            ).alias("missing_event_id"),
            count_when(
                missing("session_id")
            ).alias("missing_session_id"),
            count_when(
                missing("customer_id")
            ).alias("missing_customer_id"),
            count_when(
                missing("product_id")
            ).alias("missing_product_id"),
        )
        .orderBy("event_group")
        .show(truncate=False)
    )


def show_event_types(complete):
    print("\nEVENT TYPE SPELLINGS")

    (
        complete
        .groupBy("event_type", "event_group")
        .count()
        .orderBy("event_group", F.desc("count"))
        .show(50, truncate=False)
    )


def show_categories(complete):
    print("\nCATEGORY SPELLINGS")

    (
        complete
        .select(
            F.concat(
                F.lit("["),
                F.col("category"),
                F.lit("]"),
            ).alias("source_category"),
            "category_group",
        )
        .groupBy("source_category", "category_group")
        .count()
        .orderBy("category_group", F.desc("count"))
        .show(50, truncate=False)
    )

    print("\nPRODUCT IDENTIFIER PROFILE")

    complete.agg(
        F.countDistinct(
            "product_id_value"
        ).alias("distinct_numeric_product_ids"),
        F.min("product_id_value").alias("minimum_product_id"),
        F.max("product_id_value").alias("maximum_product_id"),
        count_when(
            ~missing("product_id")
            & F.col("product_id_value").isNull()
        ).alias("non_numeric_product_ids"),
        count_when(
            F.col("product_id_value") <= 0
        ).alias("non_positive_product_ids"),
    ).show(vertical=True, truncate=False)

    frequency = (
        complete
        .filter(F.col("product_id_value").isNotNull())
        .groupBy("product_id_value")
        .agg(
            F.count("*").alias("records"),
            F.countDistinct(
                "category_group"
            ).alias("category_count"),
        )
    )

    print("\nPRODUCT FREQUENCY PROFILE")

    frequency.agg(
        F.count("*").alias("distinct_products"),
        count_when(
            F.col("records") == 1
        ).alias("products_seen_once"),
        count_when(
            F.col("category_count") > 1
        ).alias("products_with_multiple_categories"),
    ).show(vertical=True, truncate=False)

    print("\nPRODUCTS WITH MULTIPLE OBSERVED CATEGORIES")

    (
        frequency
        .filter(F.col("category_count") > 1)
        .orderBy(F.desc("category_count"), "product_id_value")
        .show(30, truncate=False)
    )


def show_duplicates(complete):
    print("\nEVENT IDENTIFIER SUMMARY")

    complete.agg(
        F.count("*").alias("complete_records"),
        F.countDistinct(
            "event_key"
        ).alias("distinct_event_ids"),
        count_when(
            F.col("id_occurrences") > 1
        ).alias("rows_with_repeated_ids"),
        count_when(
            F.col("conflicting_id")
        ).alias("conflicting_rows"),
    ).show(vertical=True, truncate=False)

    print("\nREPEATED EVENT IDENTIFIERS")

    (
        complete
        .filter(F.col("id_occurrences") > 1)
        .withColumn(
            "duplicate_type",
            F.when(
                F.col("conflicting_id"),
                "conflicting_payloads",
            ).otherwise("identical_payloads"),
        )
        .groupBy("duplicate_type")
        .agg(
            F.countDistinct(
                "event_key"
            ).alias("affected_event_ids"),
            F.count("*").alias("affected_rows"),
            count_when(
                F.col("occurrence") > 1
            ).alias("additional_occurrences"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .orderBy("duplicate_type")
        .show(truncate=False)
    )

    print("\nPURCHASE EXPOSURE BY ROW OUTCOME")

    (
        complete
        .filter(F.col("event_group") == "purchase")
        .groupBy("outcome")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )


def show_timestamps(complete):
    print("\nTIMESTAMP FORMATS")

    (
        complete
        .groupBy("timestamp_format")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("event_ts").isNull()
            ).alias("invalid_timestamps"),
        )
        .orderBy(F.desc("records"))
        .show(truncate=False)
    )

    print("\nINVALID TIMESTAMP REPRESENTATIONS")

    (
        complete
        .filter(F.col("event_ts").isNull())
        .groupBy("event_time")
        .count()
        .orderBy(F.desc("count"))
        .show(20, truncate=False)
    )

    print("\nEVENT TIME RANGE")

    complete.agg(
        F.min("event_ts").alias("earliest_event"),
        F.max("event_ts").alias("latest_event"),
        F.min("file_modified_at").alias("earliest_file"),
        F.max("file_modified_at").alias("latest_file"),
    ).show(vertical=True, truncate=False)

    valid = complete.filter(
        F.col("arrival_delay_seconds").isNotNull()
    )

    age = F.col("arrival_delay_seconds")

    print("\nEVENT AGE AT FILE MODIFICATION")

    valid.agg(
        F.count("*").alias("valid_timestamp_rows"),
        count_when(age < 0).alias("future_dated_rows"),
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

    print("\nEVENT AGE DISTRIBUTION")

    (
        valid
        .withColumn(
            "age_band",
            F.when(age < 0, "01_future")
            .when(age <= 30, "02_up_to_30_seconds")
            .when(age <= 60, "03_30_to_60_seconds")
            .when(age <= 300, "04_1_to_5_minutes")
            .when(age <= 900, "05_5_to_15_minutes")
            .when(age <= 1800, "06_15_to_30_minutes")
            .when(age <= 3600, "07_30_to_60_minutes")
            .when(age <= 86400, "08_1_to_24_hours")
            .otherwise("09_over_24_hours"),
        )
        .groupBy("age_band")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .orderBy("age_band")
        .show(truncate=False)
    )


def show_financial_quality(complete):
    print("\nCURRENCY REPRESENTATIONS")

    (
        complete
        .groupBy("currency", "currency_code")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("event_group") == "purchase"
            ).alias("purchase_rows"),
        )
        .orderBy(F.desc("records"))
        .show(truncate=False)
    )

    print("\nQUANTITY AND PRICE QUALITY")

    (
        complete
        .groupBy("event_group")
        .agg(
            F.count("*").alias("records"),
            count_when(
                F.col("quantity_value").isNull()
            ).alias("invalid_quantity"),
            count_when(
                F.col("quantity_value") <= 0
            ).alias("non_positive_quantity"),
            count_when(
                F.col("price_value").isNull()
            ).alias("invalid_price"),
            count_when(
                F.col("price_value") <= 0
            ).alias("non_positive_price"),
            count_when(
                ~F.coalesce(
                    F.col("currency_code").isin("GHS", "GHP"),
                    F.lit(False),
                )
            ).alias("unsupported_currency"),
        )
        .orderBy("event_group")
        .show(truncate=False)
    )

    print("\nINVALID PRICE REPRESENTATIONS")

    (
        complete
        .filter(F.col("price_value").isNull())
        .groupBy("unit_price")
        .count()
        .orderBy(F.desc("count"))
        .show(20, truncate=False)
    )

    print("\nNON-POSITIVE OR INVALID QUANTITIES")

    (
        complete
        .filter(
            F.col("quantity_value").isNull()
            | (F.col("quantity_value") <= 0)
        )
        .groupBy("quantity")
        .count()
        .orderBy(F.desc("count"))
        .show(20, truncate=False)
    )


def show_scoreboard_candidates(profile):
    candidates = profile.filter(
        F.col("outcome") == "scoreboard_candidate"
    )

    print("\nPROVISIONAL SCOREBOARD BY CATEGORY")

    (
        scoreboard_counts(candidates)
        .orderBy("category_group")
        .show(50, truncate=False)
    )

    print("\nPROVISIONAL SCOREBOARD TOTALS")

    totals = candidates.agg(
        F.count("*").alias("candidate_events"),
        F.countDistinct(
            "event_key"
        ).alias("distinct_event_ids"),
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

    totals.show(vertical=True, truncate=False)

    failed = (
        totals
        .filter(
            (
                F.col("candidate_events")
                != F.col("distinct_event_ids")
            )
            | (
                F.col("candidate_events")
                != (
                    F.col("views")
                    + F.col("cart_adds")
                    + F.col("purchases")
                )
            )
        )
        .count()
    )

    if failed:
        raise RuntimeError(
            "Scoreboard candidates do not reconcile"
        )

    print("\nPURCHASE QUALITY")

    purchases = candidates.filter(
        F.col("event_group") == "purchase"
    )

    purchases.agg(
        F.count("*").alias("purchase_events"),
        count_when(
            F.col("financially_usable")
        ).alias("usable_price_and_quantity"),
        count_when(
            ~F.col("financially_usable")
        ).alias("unusable_price_or_quantity"),
        count_when(
            missing("customer_id")
        ).alias("missing_customer_id"),
        count_when(
            missing("session_id")
        ).alias("missing_session_id"),
        count_when(
            missing("product_id")
        ).alias("missing_product_id"),
    ).show(vertical=True, truncate=False)


def profile_source(spark):
    with cached_profile(spark) as profile:
        complete = profile.filter(
            F.col("structure") == "expected_width"
        )

        print("\nSOURCE LAYOUTS")

        (
            profile
            .groupBy("layout", "structure")
            .count()
            .orderBy("layout", "structure")
            .show(truncate=False)
        )

        show_missing_values(complete)
        show_duplicates(complete)
        show_event_types(complete)
        show_categories(complete)
        show_timestamps(complete)
        show_financial_quality(complete)
        show_scoreboard_candidates(profile)

        print("\nRECONCILIATION=PASS")
        print("STATUS=SUCCESS")


def main():
    spark = build_spark_session("05B-Profile-Source-Data")

    try:
        profile_source(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()