"""Shared physical source inspection and CSV parsing for Module 5B."""

import os
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

LANDING_DIR = Path(
    os.getenv("LANDING_DIR", str(PROJECT_ROOT / "landing"))
)

FILE_PATTERN = "events_*.csv"

EXPECTED_COLUMNS = (
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
)

OPTIONAL_COLUMNS = ("ab_variant",)

ALL_COLUMNS = EXPECTED_COLUMNS + OPTIONAL_COLUMNS

EXPECTED_HEADER = ",".join(EXPECTED_COLUMNS)
EXTENDED_HEADER = ",".join(ALL_COLUMNS)

EXPECTED_WIDTH = len(EXPECTED_COLUMNS)
EXTENDED_WIDTH = len(ALL_COLUMNS)

HEADER_TYPES = (
    "standard_header",
    "different_header",
    "embedded_header",
)

FILE_SCHEMA = StructType([
    StructField("path", StringType(), True),
    StructField("modificationTime", TimestampType(), True),
    StructField("length", LongType(), True),
    StructField("content", BinaryType(), True),
])

CSV_SCHEMA = ", ".join(
    f"{column} STRING" for column in ALL_COLUMNS
)

CSV_OPTIONS = {
    "mode": "PERMISSIVE",
    "quote": '"',
    "escape": '"',
    "ignoreLeadingWhiteSpace": "false",
    "ignoreTrailingWhiteSpace": "false",
}


def count_when(condition):
    """Count rows satisfying a condition."""

    return F.count(F.when(condition, 1))


def missing(column):
    """Identify null, empty and whitespace-only values."""

    value = F.col(column)

    return value.isNull() | (F.trim(value) == "")


def read_files(spark):
    """Read small diagnostic files with their original metadata."""

    if not LANDING_DIR.is_dir():
        raise FileNotFoundError(
            f"Landing directory does not exist: {LANDING_DIR}"
        )

    if not any(LANDING_DIR.glob(FILE_PATTERN)):
        raise FileNotFoundError(
            f"No shopper event files found in {LANDING_DIR}"
        )

    return (
        spark.read
        .format("binaryFile")
        .schema(FILE_SCHEMA)
        .option("pathGlobFilter", FILE_PATTERN)
        .load(str(LANDING_DIR))
        .select(
            F.regexp_extract(
                "path", r"([^/]+)$", 1
            ).alias("file_name"),
            F.col("modificationTime").alias("file_modified_at"),
            F.col("length").alias("file_bytes"),
            F.decode("content", "UTF-8").alias("content"),
        )
    )


def remove_quoted_fields(value):
    """Exclude quoted content when counting CSV delimiters."""

    return F.regexp_replace(
        value,
        r'"(?:[^"]|"")*"',
        "",
    )


def field_count(value):
    """Count fields while preserving trailing empty values."""

    return F.size(
        F.split(remove_quoted_fields(value), ",", -1)
    )


def inspect_lines(files):
    """Identify headers, supported layouts and structural exceptions."""

    content = F.regexp_replace(
        F.col("content"),
        r"(?:\r\n|\n|\r)\z",
        "",
    )

    prepared = (
        files
        .filter(F.col("file_bytes") > 0)
        .withColumn(
            "source_lines",
            F.split(content, r"\r\n|\n|\r", -1),
        )
        .withColumn(
            "first_line",
            F.element_at("source_lines", 1),
        )
    )

    first = F.col("first_line")

    has_extended_record = F.exists(
        F.col("source_lines"),
        lambda line: field_count(line) == EXTENDED_WIDTH,
    )

    prepared = prepared.withColumn(
        "layout",
        F.when(
            first == EXPECTED_HEADER,
            "standard",
        )
        .when(
            first == EXTENDED_HEADER,
            "extended",
        )
        .when(
            first.startswith(EXPECTED_COLUMNS[0] + ","),
            "unsupported_header",
        )
        .when(
            has_extended_record,
            "headerless_extended",
        )
        .otherwise("headerless_standard"),
    )

    lines = (
        prepared
        .select(
            "file_name",
            "file_modified_at",
            "layout",
            F.posexplode("source_lines").alias(
                "position", "raw_line"
            ),
        )
        .withColumn("line_number", F.col("position") + 1)
        .drop("position")
    )

    line = F.col("raw_line")

    expected_width = (
        F.when(
            F.col("layout").isin(
                "extended",
                "headerless_extended",
            ),
            EXTENDED_WIDTH,
        )
        .otherwise(EXPECTED_WIDTH)
    )

    first_line = F.col("line_number") == 1

    header_prefix = line.startswith(
        EXPECTED_COLUMNS[0] + ","
    )

    return (
        lines
        .withColumn("field_count", field_count(line))
        .withColumn("expected_width", expected_width)
        .withColumn(
            "quoted_comma",
            line.rlike(r'"[^"]*,[^"]*"'),
        )
        .withColumn(
            "structure",
            F.when(
                F.trim(line) == "",
                "blank_line",
            )
            .when(
                first_line & (line == EXPECTED_HEADER),
                "standard_header",
            )
            .when(
                first_line & header_prefix,
                "different_header",
            )
            .when(
                header_prefix,
                "embedded_header",
            )
            .when(
                F.col("layout") == "unsupported_header",
                "unsupported_layout",
            )
            .when(
                remove_quoted_fields(line).contains('"'),
                "invalid_quoting",
            )
            .when(
                F.col("field_count") < F.col("expected_width"),
                "short_record",
            )
            .when(
                F.col("field_count") > F.col("expected_width"),
                "extra_fields",
            )
            .otherwise("expected_width"),
        )
    )


def data_records(lines):
    """Exclude identified headers and blank lines."""

    return lines.filter(
        ~F.col("structure").isin(*HEADER_TYPES)
        & (F.col("structure") != "blank_line")
    )


def parse_records(records):
    """Parse supported CSV records while retaining structural failures."""

    return (
        records
        .withColumn(
            "fields",
            F.when(
                F.col("structure") == "expected_width",
                F.from_csv(
                    F.col("raw_line"),
                    CSV_SCHEMA,
                    CSV_OPTIONS,
                ),
            ),
        )
        .select(
            "file_name",
            "file_modified_at",
            "line_number",
            "raw_line",
            "structure",
            "layout",
            "field_count",
            "expected_width",
            "fields.*",
        )
    )