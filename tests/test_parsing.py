"""Unit tests for Open UA parsing, security guards, month windowing, and Parquet upserts."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest

import pyarrow.parquet as pq

from open_ua.client import (
    MIN_ALLOWED_DELAY_SECONDS,
    OpenUAClient,
    clean_exported_csv,
    parse_currency,
    parse_ua_datetime,
    validate_https_url,
)
from open_ua.pipeline import iter_months, merge_and_write_parquet, rows_to_arrow_table


class TestOpenUAParsing(unittest.TestCase):
    def test_validate_https_url(self) -> None:
        self.assertEqual(validate_https_url("https://open.ua.edu/"), "https://open.ua.edu/")
        with self.assertRaises(ValueError):
            validate_https_url("http://open.ua.edu/")
        with self.assertRaises(ValueError):
            validate_https_url("file:///etc/passwd")

    def test_client_enforces_min_delay_floor(self) -> None:
        client = OpenUAClient(min_delay_seconds=0.0)
        self.assertGreaterEqual(client.min_delay_seconds, MIN_ALLOWED_DELAY_SECONDS)

    def test_parse_currency(self) -> None:
        self.assertEqual(parse_currency("$59,514,867.50"), Decimal("59514867.50"))
        self.assertEqual(parse_currency("($66.64)"), Decimal("-66.64"))
        self.assertEqual(parse_currency("-19.19"), Decimal("-19.19"))
        self.assertEqual(parse_currency(""), Decimal("0.00"))

    def test_parse_ua_datetime(self) -> None:
        self.assertEqual(
            parse_ua_datetime("11/20/2026 9:15:02 AM"),
            dt.datetime(2026, 11, 20, 9, 15, 2),
        )
        self.assertEqual(
            parse_ua_datetime("12/1/2026 3:15:02 AM"),
            dt.datetime(2026, 12, 1, 3, 15, 2),
        )

    def test_clean_exported_csv(self) -> None:
        raw = (
            ",Date,Payee,Category,Agency,Funding Source,Transaction Number,"
            "PO Number,Check #,Check Amount,Fiscal Year,Fiscal Period\n"
            ',"11/2/2026 12:00:00 AM","ACME CORP","SUPPLIES",'
            '"THE UNIVERSITY OF ALABAMA","THE UNIVERSITY OF ALABAMA",'
            '"64283000","","","100.15","2027","2",\n'
            ",\n"
        )
        rows = clean_exported_csv(raw)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["Payee"], "ACME CORP")
        self.assertEqual(rows[0]["Check Amount"], "100.15")
        self.assertEqual(rows[0]["Fiscal Period"], "2")

    def test_iter_months_rollover(self) -> None:
        self.assertEqual(
            iter_months(today=dt.date(2026, 2, 1), lookback_months=3),
            [(2025, 11), (2025, 12), (2026, 1)],
        )
        self.assertEqual(
            iter_months(start_month="2024-01", end_month="2026-11"),
            [(y, m) for y in (2024, 2025) for m in range(1, 13)]
            + [(2026, m) for m in range(1, 12)],
        )

    def test_parquet_upsert_preserves_other_agencies(self) -> None:
        pulled = dt.datetime(2026, 12, 18, 7, 0, 0, tzinfo=dt.timezone.utc)
        ua_row = {
            "Date": "10/2/2026 12:00:00 AM",
            "Payee": "ALICE",
            "Category": "PAYROLL",
            "Agency": "THE UNIVERSITY OF ALABAMA",
            "Funding Source": "THE UNIVERSITY OF ALABAMA",
            "Transaction Number": "TX1",
            "PO Number": "",
            "Check #": "100",
            "Check Amount": "1000.00",
            "Fiscal Year": "2027",
            "Fiscal Period": "1",
        }
        uas_row = {
            "Date": "10/1/2026 12:00:00 AM",
            "Payee": "BOB",
            "Category": "PAYROLL",
            "Agency": "UA SYSTEM OFFICE",
            "Funding Source": "UA SYSTEM OFFICE",
            "Transaction Number": "BI-WEEKLY 389",
            "PO Number": "",
            "Check #": "V123",
            "Check Amount": "500.50",
            "Fiscal Year": "2027",
            "Fiscal Period": "1",
        }
        t_ua, tot_ua = rows_to_arrow_table(
            [ua_row], "2026-10", dt.datetime(2026, 11, 1, 3, 15, 2), pulled
        )
        t_uas, tot_uas = rows_to_arrow_table(
            [uas_row], "2026-10", dt.datetime(2026, 11, 20, 9, 15, 2), pulled
        )
        self.assertEqual(tot_ua, Decimal("1000.00"))
        self.assertEqual(tot_uas, Decimal("500.50"))

        with tempfile.TemporaryDirectory() as tmpdir:
            pq_path = Path(tmpdir) / "out.parquet"
            merge_and_write_parquet(pq_path, [("2026-10", "THE UNIVERSITY OF ALABAMA", t_ua)])
            self.assertEqual(pq.read_table(pq_path).num_rows, 1)

            merge_and_write_parquet(pq_path, [("2026-10", "UA SYSTEM OFFICE", t_uas)])
            tbl = pq.read_table(pq_path)
            self.assertEqual(tbl.num_rows, 2)
            self.assertEqual(
                set(tbl["agency"].to_pylist()),
                {"THE UNIVERSITY OF ALABAMA", "UA SYSTEM OFFICE"},
            )

            merge_and_write_parquet(pq_path, [("2026-10", "UA SYSTEM OFFICE", t_uas)])
            self.assertEqual(pq.read_table(pq_path).num_rows, 2)


if __name__ == "__main__":
    unittest.main()
