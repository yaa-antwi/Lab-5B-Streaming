"""Local, read-only scoreboard receipt application."""

import argparse
import json

from datetime import datetime, timezone
from getpass import getpass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit


HTML = Path(__file__).with_suffix(".html")
SQL = Path(__file__).with_suffix(".sql")

READER = "kk5b_reader"

connection = None


class ReceiptError(RuntimeError):
    """A database request or receipt operation failed."""


def validate_minute(value):
    """Convert a timezone-aware timestamp to a UTC minute."""

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError(
            "Include a timezone."
        )

    return (
        parsed.astimezone(timezone.utc)
        .replace(second=0, microsecond=0)
        .isoformat(timespec="seconds")
    )


def run_json(query, params=None):
    """Execute a parameterised read-only database query."""

    import psycopg

    if connection is None:
        raise ReceiptError(
            "Database is not configured."
        )

    try:
        with psycopg.connect(**connection) as db:

            db.execute(
                "SET TRANSACTION READ ONLY"
            )

            row = db.execute(
                query,
                params,
            ).fetchone()

            if row is None:
                raise ReceiptError(
                    "No result returned."
                )

            return row[0]

    except psycopg.Error as exc:

        print(
            "Database error:",
            exc.sqlstate or type(exc).__name__,
        )

        raise ReceiptError(
            "Database request failed. Check the server log."
        ) from exc


def discover_categories():
    """Return the categories currently available for reporting."""

    return run_json("""
        SELECT COALESCE(
            jsonb_agg(
                DISTINCT category
                ORDER BY category
            ),
            '[]'
        )
        FROM streaming.live_scoreboard
    """)


def discover_minutes(category):
    """Return available reporting minutes for one category."""

    return run_json(
        """
        SELECT COALESCE(
            jsonb_agg(
                to_char(
                    minute_start AT TIME ZONE 'UTC',
                    'YYYY-MM-DD"T"HH24:MI:SS"Z"'
                )
                ORDER BY minute_start DESC
            ),
            '[]'
        )
        FROM streaming.live_scoreboard
        WHERE category = %(category)s
        """,
        {
            "category": category,
        },
    )


def fetch_receipt(category, minute):
    """Reconstruct the selected published scoreboard entry."""

    return run_json(
        SQL.read_text(encoding="utf-8-sig"),
        {
            "category": category,
            "minute": validate_minute(minute),
        },
    )


def validate_receipt(data):
    """Check published counts and supporting event evidence."""

    receipt = data["receipt"]

    checks = {
        "scoreboard_exists": bool(
            receipt["scoreboard_exists"]
        )
    }

    for metric in (
        "views",
        "cart_adds",
        "purchases",
    ):

        published = receipt[
            "published_" + metric
        ]

        reconstructed = receipt[
            "reconstructed_" + metric
        ]

        checks[metric + "_match"] = (
            published is not None
            and published == reconstructed
        )

    count = receipt["accepted_events"]

    checks.update(

        raw_matches_valid=(
            receipt["raw_accepted_events"]
            == count
        ),

        event_ids_unique=(
            receipt["raw_unique_events"]
            == count
            == receipt["unique_events"]
        ),

        source_files_reconcile=(
            receipt["source_file_events"]
            == count
        ),

        source_file_count_matches=(
            len(data["sources"])
            == receipt["contributing_files"]
        ),

        activity_reconciles=(
            sum(
                receipt["reconstructed_" + metric]
                for metric in (
                    "views",
                    "cart_adds",
                    "purchases",
                )
            )
            == count
        ),

    )

    return checks, all(checks.values())


class Handler(BaseHTTPRequestHandler):
    """Serve the receipt interface and read-only API."""

    def reply(self, value, status=200):

        html = isinstance(value, bytes)

        body = (
            value
            if html
            else json.dumps(value).encode("utf-8")
        )

        self.send_response(status)

        self.send_header(
            "Content-Type",
            (
                "text/html; charset=utf-8"
                if html
                else "application/json; charset=utf-8"
            ),
        )

        self.send_header(
            "Cache-Control",
            "no-store",
        )

        self.send_header(
            "Content-Length",
            str(len(body)),
        )

        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):

        try:
            url = urlsplit(self.path)

            if url.path == "/":

                return self.reply(
                    HTML.read_bytes()
                )

            if url.path == "/api/categories":

                return self.reply({
                    "categories": discover_categories()
                })

            if url.path not in (
                "/api/minutes",
                "/api/receipt",
            ):

                return self.reply(
                    {"error": "Not found."},
                    404,
                )

            args = parse_qs(url.query)

            category = args.get(
                "category",
                [""],
            )[0]

            if not category.strip() or "\x00" in category:
                raise ValueError()

            if url.path == "/api/minutes":

                return self.reply({
                    "minutes": discover_minutes(category)
                })

            minute = args.get(
                "minute",
                [""],
            )[0]

            data = fetch_receipt(
                category,
                minute,
            )

            checks, passed = validate_receipt(
                data
            )

            data.update(
                checks=checks,
                status="PASS" if passed else "FAIL",
            )

            self.reply(data)

        except (ValueError, OverflowError):

            self.reply(
                {
                    "error": (
                        "Choose a category and a valid UTC minute."
                    )
                },
                400,
            )

        except (ReceiptError, OSError):

            self.reply(
                {
                    "error": (
                        "Receipt unavailable. Check the server."
                    )
                },
                503,
            )


def main():

    global connection

    parser = argparse.ArgumentParser(
        description="Run the local scoreboard receipt."
    )

    parser.add_argument(
        "--database",
        required=True,
        help="Analytics database name.",
    )

    parser.add_argument(
        "--db-port",
        type=int,
        required=True,
        help="Published PostgreSQL port.",
    )

    parser.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Local receipt website port.",
    )

    args = parser.parse_args()

    if not HTML.is_file() or not SQL.is_file():

        raise SystemExit(
            "Receipt HTML or SQL file missing."
        )

    password = getpass(
        "Reader password: "
    )

    if not password:

        raise SystemExit(
            "Reader password required."
        )

    connection = {
        "host": "127.0.0.1",
        "port": args.db_port,
        "dbname": args.database,
        "user": READER,
        "password": password,
        "connect_timeout": 5,
        "options": (
            "-c default_transaction_read_only=on "
            "-c statement_timeout=20000 "
            "-c timezone=UTC"
        ),
    }

    try:
        user = run_json(
            "SELECT current_user"
        )

    except ReceiptError as exc:

        raise SystemExit(
            str(exc)
        ) from exc

    if user != READER:

        raise SystemExit(
            "Unexpected database role."
        )

    with ThreadingHTTPServer(
        ("127.0.0.1", args.port),
        Handler,
    ) as server:

        print(
            f"Reader {user} at "
            f"http://127.0.0.1:{args.port}"
        )

        try:
            server.serve_forever()

        except KeyboardInterrupt:

            pass


if __name__ == "__main__":
    main()