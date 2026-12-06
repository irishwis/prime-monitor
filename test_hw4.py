import unittest
from datetime import date
from decimal import Decimal
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from unittest.mock import patch
import hw4 as h


def xml(day):
    effective = day - h.DAY if day.weekday() == 6 else day
    return (f'<ValCurs Date="{effective:%d.%m.%Y}"><Valute><CharCode>JPY</CharCode>'
            '<Nominal>100</Nominal><Value>50,00</Value><VunitRate>0,50</VunitRate>'
            '</Valute></ValCurs>').encode()


class RevenueTests(unittest.TestCase):
    def test_four_scenarios_and_correction(self):
        first, currency = h.period(3)
        with TemporaryDirectory() as temp, closing(h.open_cache(Path(temp)/"test.db")) as db:
            payments = h.calendar([(first, 2, 1, 15125)], first, 7)
            rows = h.report(db, payments, currency, xml)
            self.assertEqual(len(rows), 7)
            self.assertEqual(rows[0][8], Decimal("302.50"))
            self.assertEqual(rows[4][6], "2025-04-12")
            self.assertEqual(rows[1][1:4], [0, 0, 0])
            h.checks(db, payments, currency)
            self.assertEqual(h.report(db, payments, currency, xml), rows)

    def test_nominal(self):
        day = date(2025, 4, 13)
        raw = xml(day).replace(b"<VunitRate>0,50</VunitRate>", b"")
        self.assertEqual(h.parse(raw, "JPY", day), ("2025-04-12", Decimal(".5")))
        with self.assertRaises(ValueError):
            h.parse(raw, "USD", day)

    def test_retries(self):
        day = date(2025, 4, 13)
        for error in [TimeoutError(), HTTPError(h.URL, 429, "test", {}, None)]:
            with patch("hw4.fetch", side_effect=[error, error, xml(day)]) as get:
                data, reason = h.download(day, "JPY", get, lambda seconds: None)
                self.assertEqual(get.call_count, 3)
                self.assertEqual(data[1], Decimal("0.50"))
                self.assertEqual(reason, "")

    def test_dates_and_mismatch(self):
        self.assertEqual(h.period(1), (date(2025, 4, 7), "USD"))
        self.assertEqual(h.period(2), (date(2025, 4, 8), "CNY"))
        with self.assertRaisesRegex(SystemExit, "2025-04-07"):
            h.compare({"2025-04-07": [1, 1, 15]}, {"2025-04-07": [1, 1, 16]})


if __name__ == "__main__":
    unittest.main()

