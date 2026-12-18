#!/usr/bin/env python3
"""Lab 5B Job 02. Profile a fixed CSV snapshot without changing the feed."""

import csv
import re
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import config
from common.spark_session import build_spark_session, stop_spark_session
from event_generator import HEADER, CATEGORIES, VIEW_SPELLINGS, CART_SPELLINGS, BUY_SPELLINGS

# The supplied generator assigns consecutive product IDs starting at 9001.
PRODUCTS = {
    str(i): category for i, category in enumerate(
        (c for c, products in CATEGORIES.items() for _ in products), start=9001
    )
}
EVENTS = {**dict.fromkeys(VIEW_SPELLINGS, "view"),
          **dict.fromkeys(CART_SPELLINGS, "add_to_cart"),
          **dict.fromkeys(BUY_SPELLINGS, "purchase")}

SCHEMA = """
    source_file STRING, line_number INT, raw_line STRING, structure STRING,
    event_id STRING, event_type STRING, kind STRING, category STRING,
    event_day STRING, age_seconds LONG, price_ghs DECIMAL(18,2),
    issues STRING, notes STRING
"""


def event_time(value):
    """Read the four formats confirmed in Job 01. Assume UTC for naive values."""
    if re.fullmatch(r"[0-9]{13}", value):
        return datetime.fromtimestamp(int(value) / 1000, timezone.utc)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"):
        try:
            stamp = datetime.strptime(value, fmt)
            return stamp.astimezone(timezone.utc) if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def inspect_fields(fields, file_time):
    """Keep overlapping defects separate from normal variations and warnings."""
    eid, ts, sid, cid, pid, cat, label, qty, price, currency, device, city = fields[:12]
    kind = EVENTS.get(label, "unknown")
    stamp = event_time(ts)
    age = int((file_time - stamp).total_seconds()) if file_time and stamp else None
    issues, notes = [], []

    if not re.fullmatch(r"e-[0-9a-f]{13}", eid):
        issues.append("invalid event ID")
    if not stamp:
        issues.append("missing or invalid timestamp")
    if not cid:
        notes.append("anonymous customer")
    if not sid:
        notes.append("missing session")
    if kind == "unknown":
        issues.append("unknown event type")
    elif label != kind:
        notes.append("event spelling variant")

    canonical = cat.strip().lower().replace("&", "and")
    if cat not in CATEGORIES:
        notes.append("nonstandard category label")
    if not pid:
        issues.append("missing product")
    elif pid not in PRODUCTS:
        issues.append("unknown product")
    elif canonical != PRODUCTS[pid].lower():
        issues.append("category disagrees with product")
    if canonical not in {c.lower() for c in CATEGORIES}:
        issues.append("unknown category")

    if not re.fullmatch(r"-?[0-9]+", qty) or int(qty) <= 0:
        issues.append("invalid quantity")
    amount = None
    if currency == "GHp":
        notes.append("price in pesewas")
    elif currency != "GHS":
        issues.append("unknown currency")
    if price.strip().lower() in ("", "n/a", "null"):
        issues.append("missing price")
    elif not re.fullmatch(r"[0-9]{1,16}(?:\.[0-9]{1,2})?", price):
        issues.append("nonstandard price text")
    elif Decimal(price) <= 0:
        issues.append("nonpositive price")
    elif currency == "GHp" and "." in price:
        issues.append("fractional pesewa format")
    elif currency in ("GHS", "GHp"):
        amount = Decimal(price) / (100 if currency == "GHp" else 1)

    if not device or not city:
        notes.append("missing device or city")
    if city == "Lagos":
        notes.append("Lagos in generator city list")
    if "," in city:
        notes.append("quoted comma in city")
    if len(fields) == 13 and fields[12] not in ("", "A", "B"):
        notes.append("unexpected ab_variant")

    return (eid, label, kind, cat, stamp.date().isoformat() if stamp else None,
            age, amount, "|".join(issues), "|".join(notes))


def parse_file(item):
    """Keep source locations and the original line. The simulator uses one line per event."""
    path, content = item
    name = Path(path).name
    try:
        file_time = datetime.strptime(name[-19:-4], "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
    except ValueError:
        file_time = None
    widths = (12, 13)
    for number, raw in enumerate(content.splitlines(), 1):
        prefix = (name, number, raw)
        try:
            fields = next(csv.reader([raw.lstrip("\ufeff")], strict=True))
        except csv.Error:
            yield prefix + ("CSV error",) + (None,) * 9
            continue
        if number == 1 and "event_id" in fields:
            widths = (len(fields),) if fields in (HEADER, HEADER + ["ab_variant"]) else ()
            yield prefix + ("header",) + (None,) * 9
        elif len(fields) not in widths:
            reason = "unexpected header" if not widths else "wrong field count"
            # A truncated row can still carry a readable ID, as Job 01 showed.
            eid = fields[0] if widths and fields and fields[0] else None
            yield prefix + (reason, eid) + (None,) * 8
        else:
            yield prefix + ("complete",) + inspect_fields(fields, file_time)


# The first occurrence only defines which exact copy is counted as extra.
# No version of a conflicting ID is selected as the authoritative event.
PROFILE_SQL = """
WITH compared AS (
  SELECT *,
    ROW_NUMBER() OVER (PARTITION BY raw_line ORDER BY source_file, line_number) AS copy_no,
    MIN(raw_line) OVER (PARTITION BY event_id) <> MAX(raw_line) OVER (PARTITION BY event_id)
      AND event_id <> '' AS conflict,
    SUBSTR(raw_line, LENGTH(event_id) + 2) AS body
  FROM source_rows WHERE structure = 'complete'
), marked AS (
  SELECT *, MIN(event_id) OVER (PARTITION BY body) <> MAX(event_id) OVER (PARTITION BY body)
      AS shared_body
  FROM compared
)
SELECT *, CASE
    WHEN copy_no > 1 THEN 'exact repeat'
    WHEN conflict THEN 'conflicting ID'
    WHEN issues <> '' THEN 'field review'
    ELSE 'candidate'
  END AS outcome
FROM marked
"""


def report(spark):
    def show(title, query, limit=30):
        print("\n" + title)
        spark.sql(query).show(limit, truncate=False)

    show("Source lines by structure",
         "SELECT structure, COUNT(*) AS n FROM source_rows GROUP BY structure ORDER BY structure")
    show("Event spellings before deduplication", """
        SELECT kind, event_type, COUNT(*) AS n FROM profile
        GROUP BY kind, event_type ORDER BY kind, event_type""")
    show("Distinct readable IDs, including short rows", """
        SELECT COUNT(DISTINCT event_id) AS ids_in_all_rows FROM source_rows
        WHERE structure <> 'header' AND event_id <> ''""")
    show("Identity checks on complete rows", """
        SELECT COUNT(*) AS complete_rows, COUNT(DISTINCT event_id) AS distinct_ids,
          SUM(CASE WHEN copy_no > 1 THEN 1 ELSE 0 END) AS extra_copies,
          COUNT(DISTINCT CASE WHEN conflict THEN event_id END) AS conflicting_ids,
          COUNT(DISTINCT CASE WHEN shared_body THEN body END) AS bodies_with_multiple_ids
        FROM profile""")
    show("Conflicting IDs (all versions, up to 30 rows)", """
        SELECT event_id, source_file, line_number, kind, category, shared_body
        FROM profile WHERE conflict ORDER BY event_id, source_file, line_number""")

    for column in ("issues", "notes"):
        show(f"Overlapping {column} on complete rows, before deduplication", f"""
            SELECT finding, COUNT(*) AS n,
              SUM(CASE WHEN kind = 'purchase' THEN 1 ELSE 0 END) AS purchases,
              MIN(CONCAT(source_file, '#', CAST(line_number AS STRING))) AS example
            FROM profile LATERAL VIEW EXPLODE(SPLIT({column}, '[|]')) flags AS finding
            WHERE finding <> '' GROUP BY finding ORDER BY n DESC, finding""")

    show("Rows with several field issues (counted once in the final totals)", """
        SELECT source_file, line_number, event_id, issues
        FROM profile WHERE issues LIKE '%|%' ORDER BY source_file, line_number""", 10)
    show("Event age using UTC filename time as a proxy, before deduplication (not pipeline latency)", """
        SELECT band, COUNT(*) AS n, SUM(CASE WHEN kind='purchase' THEN 1 ELSE 0 END) AS purchases
        FROM (SELECT kind, CASE
          WHEN age_seconds IS NULL THEN 'unavailable'
          WHEN age_seconds < 0 THEN 'negative'
          WHEN age_seconds <= 60 THEN '01 up to 1 min'
          WHEN age_seconds <= 300 THEN '02 over 1 to 5 min'
          WHEN age_seconds <= 600 THEN '03 over 5 to 10 min'
          WHEN age_seconds <= 900 THEN '04 over 10 to 15 min'
          WHEN age_seconds <= 1800 THEN '05 over 15 to 30 min'
          WHEN age_seconds <= 86400 THEN '06 over 30 min to 24 h'
          ELSE '07 over 24 h' END AS band FROM profile) ages
        GROUP BY band ORDER BY band""")
    show("Purchase rows needing attention or sharing a body with another ID", """
        SELECT source_file, line_number, event_id, event_day, price_ghs, outcome, issues, shared_body
        FROM profile WHERE kind='purchase' AND (outcome <> 'candidate' OR shared_body)
        ORDER BY source_file, line_number""")
    show("Exclusive outcomes on complete rows, provisional for diagnosis only", """
        SELECT outcome, COUNT(*) AS n,
          SUM(CASE WHEN kind='view' THEN 1 ELSE 0 END) AS views,
          SUM(CASE WHEN kind='add_to_cart' THEN 1 ELSE 0 END) AS carts,
          SUM(CASE WHEN kind='purchase' THEN 1 ELSE 0 END) AS purchases
        FROM profile GROUP BY outcome ORDER BY outcome""")


def main():
    paths = sorted(p for p in config.LANDING_DIR.glob("*.csv")
                   if p.is_file() and not p.name.startswith((".", "_")))
    if not paths:
        raise SystemExit("No CSV files found in the configured landing directory")
    spark = build_spark_session("Lab 5B - Source profiling")
    try:
        print(f"Profiling {len(paths)} files in {config.LANDING_DIR}")
        files = spark.sparkContext.wholeTextFiles(",".join(p.as_uri() for p in paths)).cache()
        file_count = files.count()
        lines = files.map(lambda item: len(item[1].splitlines())).sum()
        source = spark.createDataFrame(files.flatMap(parse_file), SCHEMA).cache()
        source.createOrReplaceTempView("source_rows")
        profile = spark.sql(PROFILE_SQL).cache()
        profile.createOrReplaceTempView("profile")
        counts = {r.structure: r["count"] for r in source.groupBy("structure").count().collect()}
        headers = counts.get("header", 0)
        complete = counts.get("complete", 0)
        malformed = sum(n for k, n in counts.items() if k not in ("header", "complete"))
        outcomes = {r.outcome: r["count"] for r in profile.groupBy("outcome").count().collect()}
        if file_count != len(paths) or lines != sum(counts.values()) or complete != sum(outcomes.values()):
            raise RuntimeError("Source and profile counts differ. Investigate before using results.")
        report(spark)
        print(f"Reconciled {lines} lines = {headers} headers + {malformed} structural exceptions + {complete} complete rows")
        print(f"Data rows = {lines - headers}. Exclusive outcomes on complete rows = {dict(sorted(outcomes.items()))}")
        print("RESULT: PROFILE RECONCILED")
    finally:
        stop_spark_session(spark)


if __name__ == "__main__":
    main()
