#!/usr/bin/env python3
"""Job 01. Inspect a snapshot of the small CSV files in landing/."""

import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import config
from common.spark_session import build_spark_session, stop_spark_session


# Column order from event_generator.py. An optional field may follow city.
COLUMNS = [
    "event_id", "event_time", "session_id", "customer_id", "product_id",
    "category", "event_type", "quantity", "unit_price", "currency", "device", "city",
]
EXTENDED = COLUMNS + ["ab_variant"]

INSPECTION_SCHEMA = """
    source_file STRING, line_number INT, header STRING, record_type STRING,
    field_count INT, time_format STRING, raw_line STRING
"""


def timestamp_format(value):
    """Identify the generator's timestamp formats without changing the value."""
    if len(value) == 13 and value.isdigit():
        return "epoch milliseconds"
    for pattern in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"):
        try:
            datetime.strptime(value, pattern)
            return pattern
        except ValueError:
            continue
    return "missing or invalid"


def inspect_file(item):
    """Keep the file name and line number, including for malformed records."""
    path, content = item
    name = Path(path).name
    lines = content.splitlines()
    if not lines:
        yield name, 0, "empty file", "empty file", 0, None, None
        return

    header = "absent"
    widths = (len(COLUMNS), len(EXTENDED))
    for number, raw in enumerate(lines, 1):
        # The generator writes one physical line per event. Quoted commas are valid.
        try:
            fields = next(csv.reader([raw.lstrip("\ufeff")], strict=True))
        except csv.Error:
            if number == 1:
                header = "unreadable first line"
            yield name, number, header, "CSV error", None, None, raw
            continue

        width = len(fields)
        if number == 1 and "event_id" in fields:
            if fields == COLUMNS:
                header = "standard"
            elif fields == EXTENDED:
                header = "with ab_variant"
            else:
                header = "unexpected"
            widths = (width,)
            yield name, number, header, "header", width, None, raw
            continue

        if header in ("unexpected", "unreadable first line"):
            kind = "unverified layout"
        elif width < min(widths):
            kind = "short row"
        elif width > max(widths):
            kind = "extra fields"
        else:
            kind = "expected width"

        fmt = timestamp_format(fields[1]) if kind == "expected width" else None
        yield name, number, header, kind, width, fmt, raw


def main():
    landing = config.LANDING_DIR
    paths = sorted(
        p for p in landing.glob("*.csv")
        if p.is_file() and not p.name.startswith((".", "_"))
    )
    if not paths:
        raise SystemExit(f"No CSV files to inspect in {landing}")

    spark = build_spark_session("Lab 5B - Inspect source schema")
    try:
        # Read each small batch as a unit so header detection is per file.
        files = spark.sparkContext.wholeTextFiles(",".join(p.as_uri() for p in paths))
        rows = spark.createDataFrame(files.flatMap(inspect_file), INSPECTION_SCHEMA).cache()

        print(f"Inspecting {len(paths)} CSV files in {landing}")
        print("Expected source fields in order (read as text):")
        print(", ".join(COLUMNS))
        print("Optional final field: ab_variant")

        print("\nFiles by header layout")
        layouts = rows.select("source_file", "header").distinct()
        layouts.groupBy("header").count().orderBy("header").show(truncate=False)
        layouts.filter("header <> 'standard'").orderBy("source_file").show(20, False)

        print("\nRecord structure")
        structure = rows.groupBy("record_type", "field_count").count().orderBy(
            "record_type", "field_count"
        ).cache()
        structure.show(50, False)

        print("\nTimestamp formats for expected-width rows")
        rows.filter("time_format IS NOT NULL").groupBy("time_format").count().orderBy(
            "time_format"
        ).show(truncate=False)

        print("\nStructural exceptions (up to 20 examples)")
        rows.filter("record_type NOT IN ('header', 'expected width')").select(
            "source_file", "line_number", "record_type", "field_count", "raw_line"
        ).orderBy("source_file", "line_number").show(20, False)

        totals = {}
        for row in structure.collect():
            totals[row.record_type] = totals.get(row.record_type, 0) + row["count"]
        headers = totals.pop("header", 0)
        totals.pop("empty file", None)  # A file marker represents zero source lines.
        events = sum(totals.values())
        complete = totals.get("expected width", 0)
        print(f"Source lines: {headers + events} = {headers} headers + {events} data rows")
        print(f"Data rows: {events} = {complete} expected width + {events - complete} exceptions")
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
