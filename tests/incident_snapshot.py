#!/usr/bin/env python3
"""Capture consistent database fingerprints for incident recovery."""

import argparse
import json
import re

from datetime import datetime, timezone
from pathlib import Path

from run_load_test import (
    admin_database,
    database_command,
    validate_database_name,
)


SNAPSHOT_SQL = """
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

SET LOCAL TIME ZONE 'UTC';

WITH fingerprints AS (

    SELECT
        'raw_events' AS table_name,
        count(*) AS row_count,
        encode(
            sha256(
                convert_to(
                    COALESCE(
                        jsonb_agg(
                            to_jsonb(r)
                            ORDER BY r.event_id, r.payload_hash
                        )::text,
                        '[]'
                    ),
                    'UTF8'
                )
            ),
            'hex'
        ) AS content_hash

    FROM streaming.raw_events AS r

    UNION ALL

    SELECT
        'quarantine',
        count(*),
        encode(
            sha256(
                convert_to(
                    COALESCE(
                        jsonb_agg(
                            to_jsonb(q)
                            ORDER BY
                                q.source_content_hash,
                                q.source_line
                        )::text,
                        '[]'
                    ),
                    'UTF8'
                )
            ),
            'hex'
        )

    FROM streaming.quarantine AS q

    UNION ALL

    SELECT
        'scoreboard_minute',
        count(*),
        encode(
            sha256(
                convert_to(
                    COALESCE(
                        jsonb_agg(
                            to_jsonb(s)
                            ORDER BY s.minute_start, s.category
                        )::text,
                        '[]'
                    ),
                    'UTF8'
                )
            ),
            'hex'
        )

    FROM streaming.scoreboard_minute AS s

    UNION ALL

    SELECT
        'processed_batches',
        count(*),
        encode(
            sha256(
                convert_to(
                    COALESCE(
                        jsonb_agg(
                            to_jsonb(b)
                            ORDER BY b.query_id, b.batch_id
                        )::text,
                        '[]'
                    ),
                    'UTF8'
                )
            ),
            'hex'
        )

    FROM streaming.processed_batches AS b
)

SELECT jsonb_build_object(
    'database', current_database(),
    'tables',
    jsonb_agg(
        to_jsonb(f)
        ORDER BY table_name
    )
)
FROM fingerprints AS f;

COMMIT;
"""


def capture(database):
    """Capture all permanent application tables consistently."""

    original = admin_database()

    if database != original:
        validate_database_name(database, original)

    output = database_command(
        database,
        SNAPSHOT_SQL,
    )

    snapshot = json.loads(output)

    if snapshot["database"] != database:
        raise RuntimeError(
            "Unexpected database identity"
        )

    expected_tables = {
        "raw_events",
        "quarantine",
        "scoreboard_minute",
        "processed_batches",
    }

    actual_tables = {
        table["table_name"]
        for table in snapshot["tables"]
    }

    if actual_tables != expected_tables:
        raise RuntimeError(
            "Incomplete database snapshot"
        )

    if len(snapshot["tables"]) != 4:
        raise RuntimeError(
            "Unexpected snapshot table count"
        )

    for table in snapshot["tables"]:

        if table["row_count"] < 0:
            raise RuntimeError(
                "Invalid table row count"
            )

        if not re.fullmatch(
            r"[0-9a-f]{64}",
            table["content_hash"],
        ):
            raise RuntimeError(
                "Invalid table fingerprint"
            )

    return snapshot


def save_snapshot(path, snapshot):
    """Save a snapshot without replacing existing records."""

    record = {
        "captured_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "snapshot": snapshot,
    }

    with path.open(
        "x",
        encoding="utf-8",
    ) as stream:

        json.dump(
            record,
            stream,
            indent=2,
            sort_keys=True,
        )


def compare_snapshot(path, current):
    """Compare current database contents with a saved snapshot."""

    previous = json.loads(
        path.read_text(encoding="utf-8")
    )["snapshot"]

    if previous["database"] != current["database"]:
        raise RuntimeError(
            "Cannot compare different databases"
        )

    previous_tables = {
        table["table_name"]: table
        for table in previous["tables"]
    }

    passed = True

    for table in current["tables"]:

        name = table["table_name"]
        unchanged = previous_tables.get(name) == table

        status = "PASS" if unchanged else "FAIL"

        print(f"{name.upper()}_UNCHANGED={status}")

        if not unchanged:
            passed = False

    return passed


def main():

    parser = argparse.ArgumentParser(
        description="Capture or compare database fingerprints."
    )

    parser.add_argument(
        "--database",
        required=True,
    )

    mode = parser.add_mutually_exclusive_group(
        required=True
    )

    mode.add_argument(
        "--save",
        type=Path,
    )

    mode.add_argument(
        "--compare",
        type=Path,
    )

    args = parser.parse_args()

    snapshot = capture(args.database)

    print(f"DATABASE={snapshot['database']}")

    for table in snapshot["tables"]:

        name = table["table_name"].upper()

        print(
            f"{name}_ROWS="
            f"{table['row_count']}"
        )

        print(
            f"{name}_SHA256="
            f"{table['content_hash']}"
        )

    if args.save:

        save_snapshot(
            args.save,
            snapshot,
        )

        print("SNAPSHOT_CAPTURE=PASS")

        return 0

    passed = compare_snapshot(
        args.compare,
        snapshot,
    )

    print(
        "SNAPSHOT_COMPARISON=PASS"
        if passed
        else "SNAPSHOT_COMPARISON=FAIL"
    )

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())