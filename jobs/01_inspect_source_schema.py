#!/usr/bin/env python3
"""Inspect shopper feed structure and reconcile physical source lines."""

import sys
from pathlib import Path

from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from common.spark_session import build_spark_session
from common.source_reader import (
    EXPECTED_COLUMNS,
    HEADER_TYPES,
    count_when,
    data_records,
    inspect_lines,
    read_files,
)


def show_file_inventory(files):
    print("\nFILE INVENTORY")

    files.agg(
        F.count("*").alias("files"),
        F.sum("file_bytes").alias("total_bytes"),
        F.min("file_bytes").alias("smallest_file_bytes"),
        F.max("file_bytes").alias("largest_file_bytes"),
        count_when(
            F.col("file_bytes") == 0
        ).alias("empty_files"),
    ).show(truncate=False)


def show_header_coverage(files, lines):
    print("\nEXPECTED SOURCE COLUMNS")

    for position, name in enumerate(EXPECTED_COLUMNS, start=1):
        print(f"{position:02d}  {name}")

    first_lines = (
        lines
        .filter(F.col("line_number") == 1)
        .select(
            "file_name",
            F.when(
                F.col("structure") == "standard_header",
                "standard_header",
            )
            .when(
                F.col("structure") == "different_header",
                "different_header",
            )
            .otherwise("no_header")
            .alias("header_status"),
        )
    )

    coverage = (
        files
        .select("file_name")
        .join(first_lines, "file_name", "left")
        .fillna({"header_status": "empty_file"})
    )

    print("\nHEADER COVERAGE")

    (
        coverage
        .groupBy("header_status")
        .count()
        .orderBy("header_status")
        .show(truncate=False)
    )

    print("\nFILES WITHOUT A STANDARD HEADER")

    (
        coverage
        .filter(F.col("header_status") != "standard_header")
        .orderBy("file_name")
        .show(20, truncate=False)
    )

    print("\nOBSERVED HEADER VARIANTS")

    (
        lines
        .filter(F.col("structure").isin(*HEADER_TYPES))
        .groupBy("raw_line", "field_count")
        .count()
        .orderBy("raw_line")
        .show(20, truncate=False)
    )


def show_structure(lines):
    print("\nPHYSICAL LINE CLASSIFICATION")

    (
        lines
        .groupBy("structure")
        .count()
        .orderBy("structure")
        .show(truncate=False)
    )

    records = data_records(lines)

    print("\nDATA RECORD FIELD COUNTS")

    (
        records
        .groupBy("field_count")
        .count()
        .orderBy("field_count")
        .show(30, truncate=False)
    )

    print("\nSTRUCTURAL EXCEPTIONS")

    (
        lines
        .filter(
            F.col("structure").isin(
                "short_record",
                "extra_fields",
                "invalid_quoting",
                "embedded_header",
                "blank_line",
            )
        )
        .select(
            "file_name",
            "line_number",
            "field_count",
            "structure",
        )
        .orderBy("file_name", "line_number")
        .show(20, truncate=False)
    )

    print("\nQUOTED FIELDS CONTAINING COMMAS")

    (
        records
        .filter(F.col("quoted_comma"))
        .agg(
            F.count("*").alias("records_with_quoted_commas"),
            F.countDistinct("file_name").alias("affected_files"),
        )
        .show(truncate=False)
    )


def reconcile_source(lines):
    structure = F.col("structure")

    header = structure.isin(*HEADER_TYPES)
    blank = structure == "blank_line"
    record = ~header & ~blank

    summary = lines.agg(
        F.count("*").alias("physical_lines"),
        count_when(header).alias("header_lines"),
        count_when(blank).alias("blank_lines"),
        count_when(record).alias("data_records"),
        count_when(
            structure == "expected_width"
        ).alias("expected_width_records"),
        count_when(
            structure == "short_record"
        ).alias("short_records"),
        count_when(
            structure == "extra_fields"
        ).alias("extra_field_records"),
        count_when(
            structure == "invalid_quoting"
        ).alias("invalid_quoting_records"),
    )

    reconciliation = (
        summary
        .withColumn(
            "unaccounted_lines",
            F.col("physical_lines")
            - F.col("header_lines")
            - F.col("blank_lines")
            - F.col("data_records"),
        )
        .withColumn(
            "unclassified_records",
            F.col("data_records")
            - F.col("expected_width_records")
            - F.col("short_records")
            - F.col("extra_field_records")
            - F.col("invalid_quoting_records"),
        )
    )

    print("\nSOURCE RECONCILIATION")

    reconciliation.show(vertical=True, truncate=False)

    failed = (
        reconciliation
        .filter(
            (F.col("unaccounted_lines") != 0)
            | (F.col("unclassified_records") != 0)
            | (F.col("data_records") == 0)
        )
        .count()
    )

    if failed:
        raise RuntimeError(
            "Source reconciliation failed or no data records were found"
        )


def inspect_source(spark):
    files = read_files(spark)
    lines = inspect_lines(files).persist()

    try:
        show_file_inventory(files)
        show_header_coverage(files, lines)
        show_structure(lines)
        reconcile_source(lines)

        print("\nRECONCILIATION=PASS")
        print("STATUS=SUCCESS")

    finally:
        lines.unpersist(blocking=True)


def main():
    spark = build_spark_session("05B-Inspect-Source-Schema")

    try:
        inspect_source(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()