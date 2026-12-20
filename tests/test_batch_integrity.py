#!/usr/bin/env python3
"""Integration tests for PostgreSQL shopper-event batch integrity."""

import csv
import hashlib
import io
import unittest

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg import sql


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = PROJECT_ROOT / "sql"

INSTALL_FILES = (
    "01_streaming_schema.sql",
    "02_apply_batch.sql",
)

LATE_AFTER = timedelta(minutes=30)

COPY_STATEMENT = """
    COPY pg_temp.staging_events (
        source_file,
        source_content_hash,
        source_line,
        landed_at,
        raw_line,
        event_id,
        event_ts,
        session_id,
        customer_id,
        product_id,
        category_raw,
        category,
        event_type_raw,
        event_type,
        quantity,
        currency_raw,
        unit_price_ghs,
        device,
        city,
        ab_variant,
        structural_issue,
        reason_detail
    )
    FROM STDIN
"""


@dataclass(frozen=True)
class Event:
    event_id: str | None
    event_ts: datetime | None
    category: str | None
    event_type: str | None
    quantity: int | None = 1
    price: Decimal | None = Decimal("10.00")
    currency: str = "GHS"
    structural_issue: str | None = None
    raw_override: str | None = None

    def raw_line(self):
        """Create a reproducible synthetic CSV payload."""

        if self.raw_override is not None:
            return self.raw_override

        timestamp = (
            self.event_ts.strftime("%Y-%m-%d %H:%M:%S")
            if self.event_ts is not None
            else "not_a_date"
        )

        source_price = self.price

        if self.currency.upper() == "GHP" and self.price is not None:
            source_price = self.price * 100

        fields = (
            self.event_id,
            timestamp,
            "test-session",
            "",
            1,
            self.category,
            self.event_type,
            self.quantity,
            source_price,
            self.currency,
            "android",
            "Accra",
        )

        buffer = io.StringIO()

        writer = csv.writer(
            buffer,
            lineterminator="\n",
        )

        writer.writerow(fields)

        return buffer.getvalue().rstrip("\n")


class BatchIntegrityTests(unittest.TestCase):
    """Exercise the installed SQL using real PostgreSQL transactions."""

    database_name = None

    @classmethod
    def connect(cls):
        if not cls.database_name:
            raise RuntimeError("Test database is unavailable")

        return psycopg.connect(
            dbname=cls.database_name,
            connect_timeout=5,
            options="-c timezone=UTC -c statement_timeout=30000",
        )

    @classmethod
    def remove_test_database(cls):
        """Remove only the database created by this test run."""

        name = cls.database_name

        if not name:
            return

        if not name.startswith("kk5b_test_"):
            raise RuntimeError(
                "Refusing to remove a non-test database"
            )

        with psycopg.connect(
            autocommit=True,
            connect_timeout=5,
        ) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE {}").format(
                    sql.Identifier(name)
                )
            )

        print(f"TEST_DATABASE_REMOVED={name}", flush=True)

        cls.database_name = None

    @classmethod
    def setUpClass(cls):
        """Install the actual application SQL in an isolated database."""

        for filename in INSTALL_FILES:
            path = SQL_DIR / filename

            if not path.is_file():
                raise FileNotFoundError(path)

        name = f"kk5b_test_{uuid4().hex}"

        with psycopg.connect(
            autocommit=True,
            connect_timeout=5,
        ) as admin:
            admin.execute(
                sql.SQL("CREATE DATABASE {}").format(
                    sql.Identifier(name)
                )
            )

        cls.database_name = name

        cls.addClassCleanup(cls.remove_test_database)

        print(f"TEST_DATABASE_CREATED={name}", flush=True)

        with psycopg.connect(
            dbname=name,
            autocommit=True,
            connect_timeout=5,
        ) as connection:

            actual_database = connection.execute(
                "SELECT current_database()"
            ).fetchone()[0]

            if actual_database != name:
                raise RuntimeError(
                    "Connected to the wrong test database"
                )

            for filename in INSTALL_FILES:
                statement = (
                    SQL_DIR / filename
                ).read_text(encoding="utf-8-sig")

                connection.execute(
                    statement,
                    prepare=False,
                )

        print("TEST_SCHEMA_INSTALLED=PASS", flush=True)

    def setUp(self):
        """Give each test an empty, independent starting point."""

        self.query_id = uuid4()

        self.now = datetime.now(
            timezone.utc
        ).replace(microsecond=0)

        self.minute = self.now.replace(second=0)

        self.category = "fashion"

        with self.connect() as connection:
            actual_database = connection.execute(
                "SELECT current_database()"
            ).fetchone()[0]

            if (
                actual_database != self.database_name
                or not actual_database.startswith("kk5b_test_")
            ):
                raise RuntimeError(
                    "Refusing to reset a non-test database"
                )

            connection.execute("""
                TRUNCATE TABLE
                    streaming.raw_events,
                    streaming.quarantine,
                    streaming.scoreboard_minute,
                    streaming.processed_batches
            """)

        self.assertEqual(
            self.table_counts(),
            (0, 0, 0, 0),
        )

    def tearDown(self):
        """Verify trusted events and scoreboard equality after each test."""

        self.assert_database_integrity()

    def event(
        self,
        event_type="view",
        category=None,
        event_ts=None,
    ):
        return Event(
            event_id=f"event-{uuid4().hex}",
            event_ts=event_ts or self.now,
            category=category or self.category,
            event_type=event_type,
        )

    def prepare_rows(
        self,
        events,
        filename=None,
        landed_at=None,
    ):
        """Construct the staged representation of a source file."""

        filename = filename or f"events_{uuid4().hex}.csv"

        landed_at = landed_at or self.now

        raw_lines = [
            event.raw_line()
            for event in events
        ]

        content = "".join(
            line + "\n" for line in raw_lines
        ).encode("utf-8")

        content_hash = hashlib.sha256(content).digest()

        rows = []

        for position, (event, raw_line) in enumerate(
            zip(events, raw_lines),
            start=1,
        ):
            rows.append((
                filename,
                content_hash,
                position,
                landed_at,
                raw_line,
                event.event_id,
                event.event_ts,
                "test-session",
                None,
                1,
                event.category,
                event.category,
                event.event_type,
                event.event_type,
                event.quantity,
                event.currency,
                event.price,
                "android",
                "Accra",
                None,
                event.structural_issue,
                event.structural_issue,
            ))

        return rows

    def stage(self, connection, rows):
        """Transfer a complete batch using PostgreSQL COPY."""

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT streaming.prepare_batch()"
            )

            with cursor.copy(COPY_STATEMENT) as copy:
                for row in rows:
                    copy.write_row(row)

    def apply(
        self,
        connection,
        batch_id,
        expected_rows,
        query_id=None,
    ):
        """Apply an already staged batch without committing it."""

        result = connection.execute(
            """
            SELECT streaming.apply_batch(
                %s, %s, %s, %s
            )
            """,
            (
                query_id or self.query_id,
                batch_id,
                expected_rows,
                LATE_AFTER,
            ),
        ).fetchone()

        return result[0]

    def submit(
        self,
        events,
        batch_id,
        filename=None,
        landed_at=None,
        expected_rows=None,
        query_id=None,
    ):
        """Stage and commit a micro-batch using one connection."""

        rows = self.prepare_rows(
            events,
            filename=filename,
            landed_at=landed_at,
        )

        if expected_rows is None:
            expected_rows = len(rows)

        with self.connect() as connection:
            self.stage(connection, rows)

            applied = self.apply(
                connection,
                batch_id,
                expected_rows,
                query_id=query_id,
            )

        return applied

    def one(self, statement, parameters=()):
        """Return one bounded database result."""

        with self.connect() as connection:
            return connection.execute(
                statement,
                parameters,
            ).fetchone()

    def table_counts(self):
        """Read all four permanent application table counts."""

        return self.one("""
            SELECT
                (SELECT count(*)
                 FROM streaming.raw_events),

                (SELECT count(*)
                 FROM streaming.quarantine),

                (SELECT count(*)
                 FROM streaming.scoreboard_minute),

                (SELECT count(*)
                 FROM streaming.processed_batches)
        """)

    def scoreboard(self, category=None, minute=None):
        return self.one(
            """
            SELECT views, cart_adds, purchases
            FROM streaming.live_scoreboard
            WHERE category = %s
              AND minute_start = %s
            """,
            (
                category or self.category,
                minute or self.minute,
            ),
        )

    def batch_counts(self, batch_id, query_id=None):
        return self.one(
            """
            SELECT
                source_rows,
                new_events,
                duplicate_rows,
                conflicting_rows,
                quarantined_rows
            FROM streaming.processed_batches
            WHERE query_id = %s
              AND batch_id = %s
            """,
            (
                query_id or self.query_id,
                batch_id,
            ),
        )

    def business_snapshot(self):
        """Capture the small test dataset for exact before/after checks."""

        with self.connect() as connection:
            return connection.execute("""
                SELECT
                    (
                        SELECT jsonb_agg(
                            to_jsonb(r)
                            ORDER BY r.event_id, r.payload_hash
                        )
                        FROM streaming.raw_events AS r
                    ),
                    (
                        SELECT jsonb_agg(
                            to_jsonb(q)
                            ORDER BY
                                q.source_content_hash,
                                q.source_line
                        )
                        FROM streaming.quarantine AS q
                    ),
                    (
                        SELECT jsonb_agg(
                            to_jsonb(s)
                            ORDER BY s.minute_start, s.category
                        )
                        FROM streaming.scoreboard_minute AS s
                    )
            """).fetchone()

    def full_snapshot(self):
        """Include batch metadata in rollback and retry comparisons."""

        batches = self.one("""
            SELECT jsonb_agg(
                to_jsonb(b)
                ORDER BY b.query_id, b.batch_id
            )
            FROM streaming.processed_batches AS b
        """)

        return self.business_snapshot() + batches

    def assert_database_integrity(self):
        """Independently reconcile stored events and scoreboard counts."""

        with self.connect() as connection:

            duplicate_ids = connection.execute("""
                SELECT count(*)
                FROM (
                    SELECT event_id
                    FROM streaming.raw_events
                    WHERE event_status = 'accepted'
                    GROUP BY event_id
                    HAVING count(*) > 1
                ) AS duplicates
            """).fetchone()[0]

            self.assertEqual(
                duplicate_ids,
                0,
                "Multiple accepted versions of an event exist",
            )

            disputed_acceptances = connection.execute("""
                SELECT count(*)
                FROM (
                    SELECT event_id
                    FROM streaming.raw_events
                    GROUP BY event_id
                    HAVING count(*) > 1
                       AND bool_or(event_status = 'accepted')
                ) AS disputed
            """).fetchone()[0]

            self.assertEqual(
                disputed_acceptances,
                0,
                "A conflicting event remains accepted",
            )

            scoreboard_differences = connection.execute("""
                WITH expected AS (
                    SELECT
                        date_trunc(
                            'minute',
                            event_ts,
                            'UTC'
                        ) AS minute_start,

                        category,

                        count(*) FILTER (
                            WHERE event_type = 'view'
                        ) AS views,

                        count(*) FILTER (
                            WHERE event_type = 'add_to_cart'
                        ) AS cart_adds,

                        count(*) FILTER (
                            WHERE event_type = 'purchase'
                        ) AS purchases

                    FROM streaming.raw_events

                    WHERE event_status = 'accepted'

                    GROUP BY
                        date_trunc('minute', event_ts, 'UTC'),
                        category
                ),

                actual AS (
                    SELECT
                        minute_start,
                        category,
                        views,
                        cart_adds,
                        purchases

                    FROM streaming.scoreboard_minute
                ),

                differences AS (
                    (
                        SELECT * FROM expected
                        EXCEPT ALL
                        SELECT * FROM actual
                    )

                    UNION ALL

                    (
                        SELECT * FROM actual
                        EXCEPT ALL
                        SELECT * FROM expected
                    )
                )

                SELECT count(*)
                FROM differences
            """).fetchone()[0]

            self.assertEqual(
                scoreboard_differences,
                0,
                "Scoreboard differs from accepted raw activity",
            )

            unbalanced_batches = connection.execute("""
                SELECT count(*)
                FROM streaming.processed_batches
                WHERE source_rows::numeric <>
                      new_events::numeric
                      + duplicate_rows::numeric
                      + conflicting_rows::numeric
                      + quarantined_rows::numeric
            """).fetchone()[0]

            self.assertEqual(
                unbalanced_batches,
                0,
                "Committed batch reconciliation failed",
            )

    def test_01_valid_shopper_activity(self):
        events = [
            self.event("view"),
            self.event("add_to_cart"),
            self.event("purchase"),
        ]

        self.assertTrue(self.submit(events, 0))

        self.assertEqual(
            self.table_counts(),
            (3, 0, 1, 1),
        )

        self.assertEqual(
            self.scoreboard(),
            (1, 1, 1),
        )

        self.assertEqual(
            self.batch_counts(0),
            (3, 3, 0, 0, 0),
        )

    def test_02_identical_duplicates_within_batch(self):
        purchase = self.event("purchase")

        self.submit(
            [purchase, purchase, purchase],
            0,
        )

        self.assertEqual(
            self.table_counts(),
            (1, 0, 1, 1),
        )

        self.assertEqual(
            self.scoreboard(),
            (0, 0, 1),
        )

        self.assertEqual(
            self.batch_counts(0),
            (3, 1, 2, 0, 0),
        )

    def test_03_renamed_file_replay(self):
        events = [
            self.event("view"),
            self.event("add_to_cart"),
            self.event("purchase"),
        ]

        self.submit(
            events,
            0,
            filename="original.csv",
        )

        before = self.business_snapshot()

        self.assertTrue(
            self.submit(
                events,
                1,
                filename="renamed_replay.csv",
                landed_at=self.now + timedelta(minutes=5),
            )
        )

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

        self.assertEqual(
            self.batch_counts(1),
            (3, 0, 3, 0, 0),
        )

        self.assertEqual(
            self.scoreboard(),
            (1, 1, 1),
        )

    def test_04_retry_after_database_commit(self):
        events = [self.event("purchase")]

        self.assertTrue(
            self.submit(
                events,
                0,
                filename="retry.csv",
            )
        )

        before = self.full_snapshot()

        applied = self.submit(
            events,
            0,
            filename="retry.csv",
        )

        self.assertFalse(applied)

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

    def test_05_reused_batch_id_with_changed_data(self):
        self.submit(
            [self.event("view")],
            0,
            filename="batch.csv",
        )

        before = self.full_snapshot()

        with self.assertRaisesRegex(
            psycopg.errors.RaiseException,
            "Previously committed batch has different source data",
        ):
            self.submit(
                [self.event("purchase")],
                0,
                filename="batch.csv",
            )

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

    def test_06_conflict_within_batch(self):
        original = self.event("view")

        disputed = replace(
            original,
            event_type="purchase",
            category="groceries",
        )

        self.submit(
            [original, disputed],
            0,
        )

        self.assertEqual(
            self.table_counts(),
            (2, 0, 0, 1),
        )

        self.assertEqual(
            self.batch_counts(0),
            (2, 0, 0, 2, 0),
        )

        self.assertEqual(
            self.one("""
                SELECT count(*)
                FROM streaming.raw_events
                WHERE event_status = 'conflicting'
            """)[0],
            2,
        )

    def test_07_conflict_across_batches(self):
        original = self.event("view")

        disputed = replace(
            original,
            event_type="purchase",
            category="appliances",
        )

        self.submit([original], 0)

        self.assertEqual(
            self.scoreboard(),
            (1, 0, 0),
        )

        self.submit([disputed], 1)

        self.assertEqual(
            self.table_counts(),
            (2, 0, 0, 2),
        )

        self.assertIsNone(self.scoreboard())

        self.assertIsNone(
            self.scoreboard(category="appliances")
        )

        self.assertEqual(
            self.one("""
                SELECT count(*)
                FROM streaming.valid_events
            """)[0],
            0,
        )

        self.assertEqual(
            self.batch_counts(1),
            (1, 0, 0, 1, 0),
        )

        before = self.business_snapshot()

        self.submit([original], 2)

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

    def test_08_reverse_conflicting_arrival_order(self):
        original = self.event("purchase")

        other = replace(
            original,
            event_type="view",
            category="groceries",
        )

        self.submit([original], 0)
        self.submit([other], 1)

        second_id = f"event-{uuid4().hex}"

        self.submit(
            [replace(other, event_id=second_id)],
            2,
        )

        self.submit(
            [replace(original, event_id=second_id)],
            3,
        )

        self.assertEqual(
            self.table_counts(),
            (4, 0, 0, 4),
        )

        self.assertEqual(
            self.one("""
                SELECT count(*)
                FROM streaming.valid_events
            """)[0],
            0,
        )

    def test_09_malformed_and_valid_records_together(self):
        malformed = replace(
            self.event(),
            event_id=None,
            event_ts=None,
            structural_issue="SHORT_RECORD",
            raw_override="incomplete,record",
        )

        purchase = self.event("purchase")

        self.submit(
            [malformed, purchase],
            0,
        )

        self.assertEqual(
            self.table_counts(),
            (1, 1, 1, 1),
        )

        self.assertEqual(
            self.scoreboard(),
            (0, 0, 1),
        )

        self.assertEqual(
            self.one("""
                SELECT reason_code, raw_line
                FROM streaming.quarantine
            """),
            ("SHORT_RECORD", "incomplete,record"),
        )

        self.assertEqual(
            self.batch_counts(0),
            (2, 1, 0, 0, 1),
        )

    def test_10_malformed_file_replay(self):
        malformed = replace(
            self.event(),
            event_id=None,
            event_ts=None,
            structural_issue="SHORT_RECORD",
            raw_override="broken,record",
        )

        self.submit(
            [malformed],
            0,
            filename="malformed.csv",
        )

        before = self.business_snapshot()

        self.submit(
            [malformed],
            1,
            filename="replayed_malformed.csv",
        )

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

        self.assertEqual(
            self.table_counts(),
            (0, 1, 0, 2),
        )

        self.assertEqual(
            self.batch_counts(1),
            (1, 0, 0, 0, 1),
        )

    def test_11_late_purchase_previous_business_day(self):
        previous_day = self.now - timedelta(days=1)

        purchase = self.event(
            "purchase",
            event_ts=previous_day,
        )

        self.submit(
            [purchase],
            0,
            landed_at=self.now,
        )

        stored = self.one("""
            SELECT event_date, is_late
            FROM streaming.valid_events
        """)

        self.assertEqual(
            stored,
            (previous_day.date(), True),
        )

        self.assertEqual(
            self.scoreboard(
                minute=previous_day.replace(second=0)
            ),
            (0, 0, 1),
        )

        self.assertIsNone(self.scoreboard())

    def test_12_financially_unusable_purchases(self):
        missing_price = replace(
            self.event("purchase"),
            price=None,
        )

        negative_quantity = replace(
            self.event("purchase"),
            quantity=-1,
        )

        converted_purchase = replace(
            self.event("purchase"),
            quantity=2,
            price=Decimal("193.45"),
            currency="GHp",
        )

        self.submit(
            [
                missing_price,
                negative_quantity,
                converted_purchase,
            ],
            0,
        )

        result = self.one("""
            SELECT
                count(*),
                count(*) FILTER (
                    WHERE financially_usable
                ),
                count(*) FILTER (
                    WHERE NOT financially_usable
                ),
                sum(purchase_amount_ghs)
            FROM streaming.valid_events
        """)

        self.assertEqual(
            result,
            (3, 1, 2, Decimal("386.90")),
        )

        self.assertEqual(
            self.scoreboard(),
            (0, 0, 3),
        )

    def test_13_incomplete_source_transfer(self):
        before = self.full_snapshot()

        with self.assertRaisesRegex(
            psycopg.errors.RaiseException,
            "Incomplete batch",
        ):
            self.submit(
                [self.event("purchase")],
                0,
                expected_rows=2,
            )

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

    def test_14_connection_loss_before_commit(self):
        events = [
            self.event("view"),
            self.event("purchase"),
        ]

        rows = self.prepare_rows(
            events,
            filename="interrupted.csv",
        )

        before = self.full_snapshot()

        connection = self.connect()

        try:
            self.stage(connection, rows)

            self.assertTrue(
                self.apply(
                    connection,
                    batch_id=0,
                    expected_rows=len(rows),
                )
            )

            inside_transaction = connection.execute("""
                SELECT
                    (SELECT count(*)
                     FROM streaming.raw_events),

                    (SELECT count(*)
                     FROM streaming.scoreboard_minute),

                    (SELECT count(*)
                     FROM streaming.processed_batches)
            """).fetchone()

            self.assertEqual(
                inside_transaction,
                (2, 1, 1),
            )

            # Another connection must not see uncommitted changes.
            self.assertEqual(
                self.full_snapshot(),
                before,
            )

        finally:
            # Deliberately disconnect without committing.
            connection.close()

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

        self.assertTrue(
            self.submit(
                events,
                0,
                filename="interrupted.csv",
            )
        )

        self.assertEqual(
            self.table_counts(),
            (2, 0, 1, 1),
        )

        self.assertEqual(
            self.scoreboard(),
            (1, 0, 1),
        )

    def test_15_new_checkpoint_generation(self):
        events = [
            self.event("view"),
            self.event("purchase"),
        ]

        self.submit(
            events,
            0,
            filename="history.csv",
        )

        before = self.business_snapshot()

        new_query_id = uuid4()

        applied = self.submit(
            events,
            0,
            filename="history.csv",
            query_id=new_query_id,
        )

        self.assertTrue(applied)

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

        self.assertEqual(
            self.batch_counts(0, new_query_id),
            (2, 0, 2, 0, 0),
        )

        self.assertEqual(
            self.table_counts(),
            (2, 0, 1, 2),
        )

    def test_16_conflict_with_quarantined_identifier(self):
        valid = self.event("purchase")

        invalid = replace(
            valid,
            event_ts=None,
        )

        self.submit([invalid], 0)

        self.assertEqual(
            self.table_counts(),
            (0, 1, 0, 1),
        )

        self.submit([valid], 1)

        self.assertEqual(
            self.table_counts(),
            (1, 1, 0, 2),
        )

        self.assertEqual(
            self.one("""
                SELECT event_status
                FROM streaming.raw_events
            """)[0],
            "conflicting",
        )

        self.assertEqual(
            self.one("""
                SELECT count(*)
                FROM streaming.valid_events
            """)[0],
            0,
        )

        self.assertIsNone(self.scoreboard())

    def test_17_duplicate_physical_source_position(self):
        rows = self.prepare_rows(
            [self.event("purchase")],
            filename="duplicate_position.csv",
        )

        duplicate_transfer = [rows[0], rows[0]]

        before = self.full_snapshot()

        with self.assertRaisesRegex(
            psycopg.errors.RaiseException,
            "source file position was transferred more than once",
        ):
            with self.connect() as connection:
                self.stage(
                    connection,
                    duplicate_transfer,
                )

                self.apply(
                    connection,
                    batch_id=0,
                    expected_rows=2,
                )

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

    def test_18_late_correction_of_existing_minute(self):
        earlier = self.now - timedelta(hours=2)

        view = self.event(
            "view",
            event_ts=earlier,
        )

        purchase = self.event(
            "purchase",
            event_ts=earlier,
        )

        self.submit(
            [view],
            0,
            landed_at=earlier,
        )

        original_minute = earlier.replace(second=0)

        self.assertEqual(
            self.scoreboard(minute=original_minute),
            (1, 0, 0),
        )

        self.submit(
            [purchase],
            1,
            landed_at=self.now,
        )

        self.assertEqual(
            self.scoreboard(minute=original_minute),
            (1, 0, 1),
        )

        before = self.business_snapshot()

        self.submit(
            [purchase],
            2,
            landed_at=self.now,
        )

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

        self.assertEqual(
            self.table_counts(),
            (2, 0, 1, 3),
        )

    def test_19_interrupted_conflict_correction(self):
        original = self.event("purchase")

        disputed = replace(
            original,
            event_type="view",
            category="groceries",
        )

        self.submit([original], 0)

        before = self.full_snapshot()

        rows = self.prepare_rows(
            [disputed],
            filename="interrupted_conflict.csv",
        )

        connection = self.connect()

        try:
            self.stage(connection, rows)

            self.assertTrue(
                self.apply(
                    connection,
                    batch_id=1,
                    expected_rows=1,
                )
            )

            visible_inside = connection.execute("""
                SELECT count(*)
                FROM streaming.valid_events
            """).fetchone()[0]

            self.assertEqual(visible_inside, 0)

            # Existing committed results remain visible to readers.
            self.assertEqual(
                self.full_snapshot(),
                before,
            )

        finally:
            connection.close()

        self.assertEqual(
            self.full_snapshot(),
            before,
        )

        self.assertEqual(
            self.scoreboard(),
            (0, 0, 1),
        )

        self.submit(
            [disputed],
            1,
            filename="interrupted_conflict.csv",
        )

        self.assertEqual(
            self.table_counts(),
            (2, 0, 0, 2),
        )

    def test_20_competing_batch_writers(self):
        first = self.event("view")
        second = self.event("purchase")

        rows = self.prepare_rows(
            [first],
            filename="writer_one.csv",
        )

        connection = self.connect()

        try:
            self.stage(connection, rows)

            self.assertTrue(
                self.apply(
                    connection,
                    batch_id=0,
                    expected_rows=1,
                )
            )

            with self.assertRaises(
                psycopg.errors.LockNotAvailable
            ):
                self.submit(
                    [second],
                    1,
                    filename="writer_two.csv",
                )

            connection.commit()

        finally:
            connection.close()

        self.assertEqual(
            self.table_counts(),
            (1, 0, 1, 1),
        )

        self.assertTrue(
            self.submit(
                [second],
                1,
                filename="writer_two.csv",
            )
        )

        self.assertEqual(
            self.scoreboard(),
            (1, 0, 1),
        )

    def test_21_separate_malformed_occurrences(self):
        malformed = replace(
            self.event(),
            event_id=None,
            event_ts=None,
            structural_issue="SHORT_RECORD",
            raw_override="broken,record",
        )

        events = [malformed, malformed]

        self.submit(
            events,
            0,
            filename="two_errors.csv",
        )

        self.assertEqual(
            self.table_counts(),
            (0, 2, 0, 1),
        )

        before = self.business_snapshot()

        self.submit(
            events,
            1,
            filename="renamed_two_errors.csv",
        )

        self.assertEqual(
            self.business_snapshot(),
            before,
        )

        self.assertEqual(
            self.table_counts(),
            (0, 2, 0, 2),
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)