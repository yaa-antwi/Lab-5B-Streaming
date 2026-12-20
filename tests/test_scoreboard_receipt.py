"""Focused tests for SCOREBOARD RECEIPT; no live database writes."""

import unittest
from unittest.mock import patch

from reports.scoreboard_receipt import (
    ReceiptError,
    discover_categories,
    discover_minutes,
    validate_minute,
    validate_receipt,
)


class MinuteValidationTests(unittest.TestCase):
    def test_converts_offset_to_utc_minute(self):
        self.assertEqual(
            validate_minute("2026-12-19T23:08:44+00:00"),
            "2026-12-19T23:08:00+00:00",
        )

    def test_rejects_timestamp_without_timezone(self):
        with self.assertRaises(ValueError):
            validate_minute("2026-12-19 23:08:00")

    def test_rejects_invalid_timestamp(self):
        with self.assertRaises(ValueError):
            validate_minute("not-a-minute")


class DynamicDiscoveryTests(unittest.TestCase):
    @patch("reports.scoreboard_receipt.run_json")
    def test_categories_are_database_discovered(self, run_json):
        run_json.return_value = ["appliances", "beauty", "fashion"]
        self.assertEqual(discover_categories(), ["appliances", "beauty", "fashion"])
        run_json.assert_called_once()

    @patch("reports.scoreboard_receipt.run_json")
    def test_minutes_use_selected_category(self, run_json):
        run_json.return_value = ["2026-12-19T23:08:00Z"]
        self.assertEqual(discover_minutes("beauty"), ["2026-12-19T23:08:00Z"])
        self.assertIn("category", run_json.call_args.args[1])
        self.assertEqual(run_json.call_args.args[1]["category"], "beauty")


class ReceiptValidationTests(unittest.TestCase):
    def sample(self):
        return {
            "receipt": {
                "scoreboard_exists": True,
                "published_views": 1233,
                "reconstructed_views": 1233,
                "published_cart_adds": 179,
                "reconstructed_cart_adds": 179,
                "published_purchases": 40,
                "reconstructed_purchases": 40,
                "accepted_events": 1452,
                "unique_events": 1452,
                "raw_accepted_events": 1452,
                "raw_unique_events": 1452,
                "source_file_events": 1452,
                "contributing_files": 60,
            },
            "sources": [{"source_file": "one.csv"}] * 60,
        }

    def test_verified_receipt_passes(self):
        checks, passed = validate_receipt(self.sample())
        self.assertTrue(passed)
        self.assertTrue(all(checks.values()))

    def test_missing_scoreboard_fails(self):
        data = self.sample()
        data["receipt"]["scoreboard_exists"] = False
        self.assertFalse(validate_receipt(data)[1])

    def test_count_mismatch_fails(self):
        data = self.sample()
        data["receipt"]["reconstructed_views"] = 1232
        self.assertFalse(validate_receipt(data)[1])

    def test_duplicate_event_identifier_fails(self):
        data = self.sample()
        data["receipt"]["raw_unique_events"] = 1451
        self.assertFalse(validate_receipt(data)[1])

    def test_source_file_mismatch_fails(self):
        data = self.sample()
        data["receipt"]["source_file_events"] = 1451
        self.assertFalse(validate_receipt(data)[1])


if __name__ == "__main__":
    unittest.main()
