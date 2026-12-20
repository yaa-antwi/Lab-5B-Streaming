#!/usr/bin/env python3
"""Serve a dynamic, read-only SCOREBOARD RECEIPT application."""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
HTML_FILE = Path(__file__).with_name("scoreboard_receipt.html")


class ReceiptError(RuntimeError):
    """A database query or receipt validation failed."""


def validate_minute(value: str) -> str:
    """Accept an ISO timestamp and return a UTC minute string."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("Minute must be an ISO timestamp with timezone.") from exc
    if parsed.tzinfo is None:
        raise ValueError("Minute must include a timezone.")
    parsed = parsed.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return parsed.isoformat(timespec="seconds")


def run_psql(sql: str, variables: dict[str, str] | None = None) -> str:
    """Execute read-only SQL through the existing database container."""
    command = [
        "docker", "compose", "exec", "-T", "db", "psql",
        "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1",
        "-U", "kloudkart", "-d", "kloudkart",
    ]
    for key, value in (variables or {}).items():
        command.extend(["-v", f"{key}={value}"])

    result = subprocess.run(
        command,
        input=sql,
        text=True,
        capture_output=True,
        cwd=ROOT,
        timeout=30,
        check=False,
    )
    if result.returncode:
        raise ReceiptError(result.stderr.strip() or "Database query failed.")
    return result.stdout.strip()


def run_json(sql: str, variables: dict[str, str] | None = None):
    output = run_psql(sql, variables)
    if not output:
        raise ReceiptError("Database returned no result.")
    try:
        return json.loads(output)
    except json.JSONDecodeError as exc:
        raise ReceiptError("Database returned invalid JSON.") from exc


def discover_categories():
    sql = r"""
    BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
    SET LOCAL statement_timeout = '15s';
    SELECT coalesce(
        jsonb_agg(category ORDER BY category), '[]'::jsonb
    )::text
    FROM (
        SELECT DISTINCT category
        FROM streaming.live_scoreboard
        WHERE category IS NOT NULL AND btrim(category) <> ''
    ) AS categories;
    COMMIT;
    """
    return run_json(sql)


def discover_minutes(category: str):
    sql = r"""
    BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
    SET LOCAL statement_timeout = '15s';
    SELECT coalesce(
        jsonb_agg(
            to_char(minute_start AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
            ORDER BY minute_start DESC
        ), '[]'::jsonb
    )::text
    FROM streaming.live_scoreboard
    WHERE category = :'category';
    COMMIT;
    """
    return run_json(sql, {"category": category})


def fetch_receipt(category: str, minute: str):
    minute_utc = validate_minute(minute)
    sql = r"""
    BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
    SET LOCAL TIME ZONE 'UTC';
    SET LOCAL statement_timeout = '20s';

    WITH selected AS (
        SELECT
            :'category'::text AS category,
            date_trunc('minute', :'minute'::timestamptz, 'UTC') AS minute_start
    ),
    expected AS (
        SELECT
            v.minute_start AS minute_start,
            v.category AS category,
            count(*) FILTER (WHERE v.event_type = 'view') AS views,
            count(*) FILTER (WHERE v.event_type = 'add_to_cart') AS cart_adds,
            count(*) FILTER (WHERE v.event_type = 'purchase') AS purchases,
            count(*) AS accepted_events,
            count(DISTINCT v.event_id) AS unique_events
        FROM streaming.valid_events AS v
        CROSS JOIN selected AS s
        WHERE v.minute_start = s.minute_start
          AND v.category = s.category
        GROUP BY v.minute_start, v.category
    ),
    actual AS (
        SELECT
            b.minute_start AS minute_start,
            b.category AS category,
            b.views AS views,
            b.cart_adds AS cart_adds,
            b.purchases AS purchases,
            b.updated_at AS updated_at
        FROM streaming.live_scoreboard AS b
        CROSS JOIN selected AS s
        WHERE b.minute_start = s.minute_start
          AND b.category = s.category
    ),
    accepted_raw AS (
        SELECT
            r.event_id, r.event_ts, r.event_type, r.product_id,
            r.source_file, r.source_line, r.landed_at, r.ingested_at, r.is_late
        FROM streaming.raw_events AS r
        CROSS JOIN selected AS s
        WHERE r.event_status = 'accepted'
          AND r.category = s.category
          AND r.event_ts >= s.minute_start
          AND r.event_ts < s.minute_start + interval '1 minute'
    ),
    source_summary AS (
        SELECT
            ar.source_file AS source_file,
            count(*) AS accepted_events,
            count(*) FILTER (WHERE ar.event_type = 'view') AS views,
            count(*) FILTER (WHERE ar.event_type = 'add_to_cart') AS cart_adds,
            count(*) FILTER (WHERE ar.event_type = 'purchase') AS purchases
        FROM accepted_raw AS ar
        GROUP BY ar.source_file
    ),
    conflicts AS (
        SELECT
            r.event_id, r.event_ts, r.category, r.source_file,
            r.source_line, encode(r.payload_hash, 'hex') AS payload_hash
        FROM streaming.raw_events AS r
        CROSS JOIN selected AS s
        WHERE r.event_status = 'conflicting'
          AND r.category = s.category
          AND r.event_ts >= s.minute_start
          AND r.event_ts < s.minute_start + interval '1 minute'
    ),
    batch_totals AS (
        SELECT
            count(*) AS committed_batches,
            coalesce(sum(pb.source_rows), 0) AS source_occurrences,
            coalesce(sum(pb.new_events), 0) AS new_events,
            coalesce(sum(pb.duplicate_rows), 0) AS duplicates,
            coalesce(sum(pb.conflicting_rows), 0) AS conflicts,
            coalesce(sum(pb.quarantined_rows), 0) AS quarantined,
            coalesce(sum(pb.source_rows - pb.new_events - pb.duplicate_rows
                         - pb.conflicting_rows - pb.quarantined_rows), 0) AS unaccounted
        FROM streaming.processed_batches AS pb
    ),
    quarantine_totals AS (
        SELECT q.reason_code AS reason_code, count(*) AS records
        FROM streaming.quarantine AS q
        GROUP BY q.reason_code
    )
    SELECT jsonb_build_object(
        'receipt', (
            SELECT jsonb_build_object(
                'category', s.category,
                'minute_start', s.minute_start,
                'scoreboard_updated_at', a.updated_at,
                'scoreboard_exists', a.minute_start IS NOT NULL,
                'published_views', a.views,
                'reconstructed_views', coalesce(e.views, 0),
                'published_cart_adds', a.cart_adds,
                'reconstructed_cart_adds', coalesce(e.cart_adds, 0),
                'published_purchases', a.purchases,
                'reconstructed_purchases', coalesce(e.purchases, 0),
                'accepted_events', coalesce(e.accepted_events, 0),
                'unique_events', coalesce(e.unique_events, 0),
                'raw_accepted_events', (SELECT count(*) FROM accepted_raw),
                'raw_unique_events', (SELECT count(DISTINCT event_id) FROM accepted_raw),
                'source_file_events', (SELECT coalesce(sum(ss.accepted_events), 0) FROM source_summary AS ss),
                'contributing_files', (SELECT count(*) FROM source_summary)
            )
            FROM selected AS s
            LEFT JOIN expected AS e ON e.minute_start = s.minute_start AND e.category = s.category
            LEFT JOIN actual AS a ON a.minute_start = s.minute_start AND a.category = s.category
        ),
        'sources', (SELECT coalesce(jsonb_agg(to_jsonb(ss) ORDER BY ss.source_file), '[]'::jsonb) FROM source_summary AS ss),
        'events', (
            SELECT coalesce(jsonb_agg(jsonb_build_object(
                'event_id', ar.event_id,
                'event_ts', ar.event_ts,
                'event_type', ar.event_type,
                'product_id', ar.product_id,
                'source_file', ar.source_file,
                'source_line', ar.source_line,
                'landed_at', ar.landed_at,
                'ingested_at', ar.ingested_at,
                'is_late', ar.is_late
            ) ORDER BY ar.source_file, ar.source_line), '[]'::jsonb)
            FROM accepted_raw AS ar
        ),
        'conflicts', (SELECT coalesce(jsonb_agg(to_jsonb(c) ORDER BY c.event_id, c.source_file), '[]'::jsonb) FROM conflicts AS c),
        'batch_totals', (SELECT to_jsonb(bt) FROM batch_totals AS bt),
        'quarantine_totals', (SELECT coalesce(jsonb_agg(to_jsonb(qt) ORDER BY qt.reason_code), '[]'::jsonb) FROM quarantine_totals AS qt)
    )::text;
    COMMIT;
    """
    return run_json(sql, {"category": category, "minute": minute_utc})


def validate_receipt(data: dict):
    r = data["receipt"]
    checks = {
        "scoreboard_exists": bool(r["scoreboard_exists"]),
        "views_match": r["published_views"] is not None and r["published_views"] == r["reconstructed_views"],
        "cart_additions_match": r["published_cart_adds"] is not None and r["published_cart_adds"] == r["reconstructed_cart_adds"],
        "purchases_match": r["published_purchases"] is not None and r["published_purchases"] == r["reconstructed_purchases"],
        "raw_matches_valid": r["raw_accepted_events"] == r["accepted_events"],
        "event_ids_unique": r["raw_unique_events"] == r["raw_accepted_events"] == r["unique_events"],
        "source_files_reconcile": r["source_file_events"] == r["raw_accepted_events"],
        "source_file_count_matches": len(data["sources"]) == r["contributing_files"],
    }
    return checks, all(checks.values())


class Handler(BaseHTTPRequestHandler):
    def send_json(self, value, status=200):
        body = json.dumps(value, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        try:
            if parsed.path == "/":
                body = HTML_FILE.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if parsed.path == "/api/categories":
                self.send_json({"categories": discover_categories()})
                return
            if parsed.path == "/api/minutes":
                category = params.get("category", [""])[0]
                if not category:
                    raise ValueError("Choose a category.")
                self.send_json({"minutes": discover_minutes(category)})
                return
            if parsed.path == "/api/receipt":
                category = params.get("category", [""])[0]
                minute = params.get("minute", [""])[0]
                if not category or not minute:
                    raise ValueError("Choose a category and reporting minute.")
                data = fetch_receipt(category, minute)
                checks, passed = validate_receipt(data)
                data["checks"] = checks
                data["status"] = "PASS" if passed else "FAIL"
                self.send_json(data)
                return
            self.send_json({"error": "Not found."}, 404)
        except (ValueError, ReceiptError, subprocess.TimeoutExpired) as exc:
            self.send_json({"error": str(exc)}, 400)

    def log_message(self, fmt, *args):
        print("[receipt] " + fmt % args)


def main():
    parser = argparse.ArgumentParser(description="Run the interactive SCOREBOARD RECEIPT website.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    if not HTML_FILE.is_file():
        raise SystemExit(f"Website file not found: {HTML_FILE}")
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"SCOREBOARD_RECEIPT_URL=http://{args.host}:{args.port}")
    print("DATABASE_ACCESS=READ_ONLY")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping SCOREBOARD RECEIPT.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
