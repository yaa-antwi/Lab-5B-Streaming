"""Small checks of money, classification and timestamp rules. No database writes."""
import sys
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.shopper_parser import normalise, parse_time


class ParserTests(unittest.TestCase):
    def test_missing_product(self):
        row = ["e-0123456789abc", "2026-12-17 12:00:00", "", "", "", "Fashion",
               "checkout", "2", "270268", "GHp", "web", "Accra"]
        result = normalise(row)
        self.assertEqual(result[1:5], ("Fashion", "purchase", 2, Decimal("2702.68")))
        self.assertIn("missing_product", result[-1])
        self.assertIn("missing_session", result[-1])

    def test_unreliable_amount(self):
        for price, currency in [("12.50","GHp"), ("N/A","GHS"), ("0","GHS"), ("12","USD")]:
            row = ["e-0123456789abc", "2026-12-17 12:00:00", "", "", "9001", "Fashion",
                   "Purchase", "-1", price, currency, "web", "Accra"]
            result = normalise(row)
            self.assertEqual(result[1:5], ("Phones and Accessories", "purchase", None, None))
            self.assertIn("category_mismatch", result[-1])
            self.assertIn("invalid_quantity", result[-1])

    def test_event_time(self):
        instant = parse_time("2026-12-17 12:00:00")
        self.assertIsNotNone(instant)
        self.assertEqual(instant, parse_time("17/12/2026 12:00"))
        self.assertEqual(instant, parse_time("2026-12-17T13:00:00+01:00"))
        self.assertEqual(instant, parse_time(str(int(instant.timestamp()*1000))))
        self.assertIsNone(parse_time("31/02/2026 12:00"))


if __name__ == "__main__":
    unittest.main()
