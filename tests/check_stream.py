"""Read-only reconciliation of a stopped lab capture against the independent reference."""
import hashlib
import sys
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common import config
from reference_counts import reference


def main():
    paths = sorted(p for p in config.LANDING_DIR.glob("*.csv")
                   if p.is_file() and not p.name.startswith((".", "_")))
    if not paths:
        raise SystemExit("No CSV files")
    counts, expected, buckets = reference(paths)
    hashes = {p.name: hashlib.sha256(p.read_bytes()).digest() for p in paths}
    with psycopg.connect(**config.get_database_config(), connect_timeout=5) as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute("SET LOCAL TIME ZONE 'UTC'")
        files = dict(db.execute("SELECT source_file,file_hash FROM streaming.source_files"))
        lines = db.execute("SELECT sum(total_lines) FROM streaming.source_files").fetchone()[0]
        events = {eid: (minute.isoformat(), cat, kind) for eid, minute, cat, kind in db.execute(
            "SELECT event_id,date_trunc('minute',event_time),category,event_type FROM streaming.shopper_events WHERE is_eligible")}
        actual = {(minute.isoformat(), cat, kind): n
                  for minute, cat, *values in db.execute(
                      "SELECT window_start,category,views,cart_additions,purchases FROM streaming.category_scoreboard")
                  for kind,n in zip(("view","add_to_cart","purchase"),values) if n}
    for label, wanted, result in (("file hashes",hashes,files), ("physical lines",counts["lines"],lines),
                                  ("event IDs and assignments",expected,events), ("scoreboard",buckets,actual)):
        if wanted != result:
            raise SystemExit(f"FAIL {label}. Compare the stopped folder with the whole Lab 5B database.")
        print(f"PASS {label} ({len(result) if isinstance(result,dict) else result})")


if __name__ == "__main__":
    main()
