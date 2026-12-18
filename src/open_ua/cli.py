"""Command-line interface for the Open UA Expenditures Parquet collector."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

from open_ua.client import MIN_ALLOWED_DELAY_SECONDS, OpenUAClient
from open_ua.pipeline import BatchOutcome, sync_expenditures


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="open-ua-fetch",
        description=(
            "Polite, rate-limited incremental collector for University of Alabama "
            "expenditure records (https://open.ua.edu/) with import_date tracking "
            "and local Parquet storage."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/ua_expenditures.parquet"),
        help="Path to the local Parquet output file (default: data/ua_expenditures.parquet).",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help="Optional path to manifest JSON (default: <output_dir>/manifest.json).",
    )
    parser.add_argument(
        "--lookback-months",
        type=int,
        default=3,
        help=(
            "Number of prior completed calendar months to scan for unseen import_dates "
            "(default: 3). Ignored when --start-month/--end-month are given."
        ),
    )
    parser.add_argument(
        "--start-month",
        type=str,
        default=None,
        help="Explicit start month for backfill (YYYY-MM).",
    )
    parser.add_argument(
        "--end-month",
        type=str,
        default=None,
        help="Explicit end month for backfill (YYYY-MM).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.5,
        help=(
            f"Minimum seconds between HTTP requests (default: 1.5, minimum enforced: "
            f"{MIN_ALLOWED_DELAY_SECONDS}s) to avoid overloading open.ua.edu."
        ),
    )
    parser.add_argument(
        "--checkpoint-every",
        type=int,
        default=6,
        help=(
            "Flush downloaded batches to Parquet + manifest every N months during "
            "multi-month backfills so runs are resumable (default: 6)."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download batches even if their (source_month, agency, import_date) is already captured.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Probe live import dates and report what would be downloaded without writing files.",
    )
    return parser


def _print_outcome(outcome: BatchOutcome) -> None:
    amt = f"${outcome.total_amount:,.2f}" if outcome.total_amount is not None else "n/a"
    imp = outcome.import_date or "none"
    print(
        f"[{outcome.action:16s}] {outcome.source_month} | {outcome.agency:25s} | "
        f"import_date={imp:19s} | rows={outcome.row_count:6,d} | total={amt}",
        flush=True,
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    client = OpenUAClient(min_delay_seconds=args.delay)
    outcomes = sync_expenditures(
        output_parquet=args.output,
        manifest_path=args.manifest,
        lookback_months=args.lookback_months,
        start_month=args.start_month,
        end_month=args.end_month,
        force=args.force,
        dry_run=args.dry_run,
        checkpoint_every=args.checkpoint_every,
        client=client,
        on_outcome=_print_outcome,
    )

    downloaded = sum(1 for o in outcomes if o.action == "downloaded")
    print(f"\nTotal HTTP requests made: {client.request_count}", flush=True)
    if downloaded and not args.dry_run:
        print(f"Updated Parquet file: {args.output.resolve()}", flush=True)
    elif not args.dry_run:
        print("No new import batches found; Parquet file unchanged.", flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
