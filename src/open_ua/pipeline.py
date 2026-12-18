"""Incremental capture pipeline with import_date tracking, rate-limited backfill, and Parquet storage."""

from __future__ import annotations

import calendar
from collections import defaultdict
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
from typing import Callable, Iterable

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from open_ua.client import (
    KNOWN_AGENCIES,
    OpenUAClient,
    ProbeResult,
    parse_currency,
    parse_ua_date,
)

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("transaction_date", pa.date32(), nullable=False),
        pa.field("payee", pa.string(), nullable=True),
        pa.field("category", pa.string(), nullable=True),
        pa.field("agency", pa.string(), nullable=False),
        pa.field("funding_source", pa.string(), nullable=True),
        pa.field("transaction_number", pa.string(), nullable=True),
        pa.field("po_number", pa.string(), nullable=True),
        pa.field("check_number", pa.string(), nullable=True),
        pa.field("check_amount", pa.decimal128(14, 2), nullable=False),
        pa.field("fiscal_year", pa.int16(), nullable=True),
        pa.field("fiscal_period", pa.int8(), nullable=True),
        pa.field("import_date", pa.timestamp("ms"), nullable=True),
        pa.field("source_month", pa.string(), nullable=False),
        pa.field("pulled_at_utc", pa.timestamp("ms", tz="UTC"), nullable=False),
    ]
)


@dataclass(frozen=True)
class BatchOutcome:
    """Summary of one (source_month, agency) evaluation or download."""

    source_month: str
    agency: str
    action: str  # "downloaded", "skipped_existing", "pending_empty", "would_download"
    import_date: str | None
    row_count: int
    total_amount: Decimal | None


def parse_year_month(ym: str) -> tuple[int, int]:
    """Parse 'YYYY-MM' into (year, month)."""
    parts = ym.strip().split("-")
    if len(parts) != 2:
        raise ValueError(f"Expected YYYY-MM, got {ym!r}")
    year, month = int(parts[0]), int(parts[1])
    if not (1 <= month <= 12):
        raise ValueError(f"Month out of range in {ym!r}")
    return year, month


def month_bounds(year: int, month: int) -> tuple[dt.date, dt.date]:
    """Return (first_day, last_day) for a calendar month."""
    last_day = calendar.monthrange(year, month)[1]
    return dt.date(year, month, 1), dt.date(year, month, last_day)


def iter_months(
    today: dt.date | None = None,
    lookback_months: int = 3,
    start_month: str | None = None,
    end_month: str | None = None,
) -> list[tuple[int, int]]:
    """Build an ordered list of (year, month) tuples to scan.

    When start_month/end_month are omitted, returns the prior `lookback_months`
    completed calendar months before `today`.
    """
    today = today or dt.date.today()

    if start_month or end_month:
        if start_month and not end_month:
            sy, sm = parse_year_month(start_month)
            ey, em = sy, sm
        elif end_month and not start_month:
            ey, em = parse_year_month(end_month)
            sy, sm = ey, em
        else:
            assert start_month is not None and end_month is not None
            sy, sm = parse_year_month(start_month)
            ey, em = parse_year_month(end_month)

        if (sy, sm) > (ey, em):
            raise ValueError(f"start_month ({start_month}) > end_month ({end_month})")

        out: list[tuple[int, int]] = []
        y, m = sy, sm
        while (y, m) <= (ey, em):
            out.append((y, m))
            m += 1
            if m > 12:
                m = 1
                y += 1
        return out

    if lookback_months < 1:
        raise ValueError("lookback_months must be >= 1")

    y, m = today.year, today.month
    months: list[tuple[int, int]] = []
    for _ in range(lookback_months):
        m -= 1
        if m == 0:
            m = 12
            y -= 1
        months.append((y, m))
    months.reverse()
    return months


def _nullable_str(val: str | None) -> str | None:
    if val is None:
        return None
    s = val.strip()
    return s if s else None


def _nullable_int(val: str | None) -> int | None:
    s = _nullable_str(val)
    return int(s) if s is not None else None


def rows_to_arrow_table(
    rows: list[dict[str, str]],
    source_month: str,
    import_date: dt.datetime | None,
    pulled_at_utc: dt.datetime,
) -> tuple[pa.Table, Decimal]:
    """Convert cleaned CSV dict rows into a typed PyArrow Table and sum Check Amount."""
    tx_dates: list[dt.date] = []
    payees: list[str | None] = []
    categories: list[str | None] = []
    agencies: list[str] = []
    funding_sources: list[str | None] = []
    tx_nums: list[str | None] = []
    po_nums: list[str | None] = []
    check_nums: list[str | None] = []
    amounts: list[Decimal] = []
    fys: list[int | None] = []
    fps: list[int | None] = []

    total = Decimal("0.00")
    for row in rows:
        tx_dates.append(parse_ua_date(row["Date"]))
        payees.append(_nullable_str(row.get("Payee")))
        categories.append(_nullable_str(row.get("Category")))
        agencies.append((row.get("Agency") or "").strip())
        funding_sources.append(_nullable_str(row.get("Funding Source")))
        tx_nums.append(_nullable_str(row.get("Transaction Number")))
        po_nums.append(_nullable_str(row.get("PO Number")))
        check_nums.append(_nullable_str(row.get("Check #")))

        amt = parse_currency(row.get("Check Amount", ""))
        amounts.append(amt)
        total += amt

        fys.append(_nullable_int(row.get("Fiscal Year")))
        fps.append(_nullable_int(row.get("Fiscal Period")))

    n = len(rows)
    table = pa.table(
        {
            "transaction_date": pa.array(tx_dates, type=pa.date32()),
            "payee": pa.array(payees, type=pa.string()),
            "category": pa.array(categories, type=pa.string()),
            "agency": pa.array(agencies, type=pa.string()),
            "funding_source": pa.array(funding_sources, type=pa.string()),
            "transaction_number": pa.array(tx_nums, type=pa.string()),
            "po_number": pa.array(po_nums, type=pa.string()),
            "check_number": pa.array(check_nums, type=pa.string()),
            "check_amount": pa.array(amounts, type=pa.decimal128(14, 2)),
            "fiscal_year": pa.array(fys, type=pa.int16()),
            "fiscal_period": pa.array(fps, type=pa.int8()),
            "import_date": pa.array([import_date] * n, type=pa.timestamp("ms")),
            "source_month": pa.array([source_month] * n, type=pa.string()),
            "pulled_at_utc": pa.array(
                [pulled_at_utc] * n, type=pa.timestamp("ms", tz="UTC")
            ),
        },
        schema=PARQUET_SCHEMA,
    )
    return table, total


def load_manifest(manifest_path: Path) -> dict[str, dict]:
    """Load previously captured batch metadata from manifest.json."""
    if not manifest_path.exists():
        return {}
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def save_manifest(manifest_path: Path, manifest: dict[str, dict]) -> None:
    """Atomically write manifest.json."""
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = manifest_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, manifest_path)


def merge_and_write_parquet(
    parquet_path: Path,
    new_batches: list[tuple[str, str, pa.Table]],
) -> int:
    """Upsert new (source_month, agency) tables into a single Parquet file atomically."""
    if not new_batches:
        return 0

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    tables_to_combine: list[pa.Table] = []

    if parquet_path.exists():
        existing = pq.read_table(parquet_path).cast(PARQUET_SCHEMA)
        replace_keys = {(sm, ag) for sm, ag, _ in new_batches}

        keep_mask: pa.Array | None = None
        for sm, ag in replace_keys:
            match_sm = pc.equal(existing["source_month"], sm)
            match_ag = pc.equal(existing["agency"], ag)
            is_replaced = pc.and_(match_sm, match_ag)
            keep_this = pc.invert(is_replaced)
            keep_mask = keep_this if keep_mask is None else pc.and_(keep_mask, keep_this)

        if keep_mask is not None:
            kept = existing.filter(keep_mask)
            if kept.num_rows > 0:
                tables_to_combine.append(kept)

    for _, _, tbl in new_batches:
        if tbl.num_rows > 0:
            tables_to_combine.append(tbl)

    combined = pa.concat_tables(tables_to_combine)
    combined = combined.sort_by(
        [
            ("source_month", "ascending"),
            ("transaction_date", "ascending"),
            ("agency", "ascending"),
            ("payee", "ascending"),
        ]
    )

    tmp_path = parquet_path.with_suffix(".parquet.tmp")
    pq.write_table(combined, tmp_path, compression="zstd")
    os.replace(tmp_path, parquet_path)
    return combined.num_rows


def _discover_month_probes(
    client: OpenUAClient,
    start_date: dt.date,
    end_date: dt.date,
    known_agencies: Iterable[str] = KNOWN_AGENCIES,
) -> tuple[ProbeResult | None, dict[str, ProbeResult], list[dict[str, str]] | None]:
    """Probe a month across agencies using minimal HTTP requests.

    Returns (all_probe, agency_probes, preloaded_all_csv_rows).
    - Short-circuits remaining known agency probes once agency totals equal all_probe.search_total.
    - Auto-discovers any new unknown agency if known totals fall short of all_probe.search_total.
    """
    all_probe = client.probe(start_date, end_date, agency="")
    if not all_probe.has_results:
        return None, {}, None

    probes: dict[str, ProbeResult] = {}
    agency_sum = Decimal("0.00")
    for ag in known_agencies:
        # Short-circuit: if already accounted for 100% of the month's total, skip extra probes.
        if (
            probes
            and all_probe.search_total is not None
            and agency_sum == all_probe.search_total
        ):
            break
        p = client.probe(start_date, end_date, agency=ag)
        if p.has_results:
            probes[ag] = p
            if p.search_total is not None:
                agency_sum += p.search_total

    preloaded_all_rows: list[dict[str, str]] | None = None
    if all_probe.search_total is not None and agency_sum != all_probe.search_total:
        preloaded_all_rows = client.export_csv(all_probe)
        discovered = sorted(
            {(r.get("Agency") or "").strip() for r in preloaded_all_rows} - set(probes)
        )
        for ag in discovered:
            if not ag:
                continue
            p = client.probe(start_date, end_date, agency=ag)
            if p.has_results:
                probes[ag] = p

    return all_probe, probes, preloaded_all_rows


def sync_expenditures(
    output_parquet: Path,
    manifest_path: Path | None = None,
    lookback_months: int = 3,
    start_month: str | None = None,
    end_month: str | None = None,
    force: bool = False,
    dry_run: bool = False,
    checkpoint_every: int = 6,
    today: dt.date | None = None,
    client: OpenUAClient | None = None,
    on_outcome: Callable[[BatchOutcome], None] | None = None,
) -> list[BatchOutcome]:
    """Scan months in the window and capture any unseen import_date batches efficiently."""
    client = client or OpenUAClient()
    manifest_path = manifest_path or output_parquet.parent / "manifest.json"
    manifest = load_manifest(manifest_path)

    if not output_parquet.exists() and manifest:
        manifest = {}

    months = iter_months(
        today=today,
        lookback_months=lookback_months,
        start_month=start_month,
        end_month=end_month,
    )

    outcomes: list[BatchOutcome] = []
    pending_batches: list[tuple[str, str, pa.Table]] = []
    months_since_checkpoint = 0

    def emit(outcome: BatchOutcome) -> None:
        outcomes.append(outcome)
        if on_outcome is not None:
            on_outcome(outcome)

    def flush_checkpoint() -> None:
        nonlocal pending_batches, months_since_checkpoint
        if pending_batches and not dry_run:
            merge_and_write_parquet(output_parquet, pending_batches)
            save_manifest(manifest_path, manifest)
            pending_batches = []
            months_since_checkpoint = 0

    for year, month in months:
        source_month = f"{year:04d}-{month:02d}"
        start_date, end_date = month_bounds(year, month)

        # Fast skip before any HTTP call when manifest already holds all known agencies
        # only if caller explicitly wants fast resume? No—we still probe live totals
        # to catch late amendments, unless both agencies are probed and unchanged.
        all_probe, probes, preloaded_all_rows = _discover_month_probes(
            client, start_date, end_date
        )

        if not probes or all_probe is None:
            emit(
                BatchOutcome(
                    source_month=source_month,
                    agency="*",
                    action="pending_empty",
                    import_date=None,
                    row_count=0,
                    total_amount=None,
                )
            )
            continue

        for ag in KNOWN_AGENCIES:
            if ag not in probes:
                emit(
                    BatchOutcome(
                        source_month=source_month,
                        agency=ag,
                        action="pending_empty",
                        import_date=None,
                        row_count=0,
                        total_amount=None,
                    )
                )

        # Determine which agencies in this month need downloading vs skipping.
        agencies_to_fetch: list[str] = []
        for agency, probe in sorted(probes.items()):
            imp_dt = probe.primary_import_date
            imp_iso = imp_dt.isoformat() if imp_dt else None
            total_str = str(probe.search_total) if probe.search_total is not None else None
            key = f"{source_month}|{agency}"
            prev = manifest.get(key)

            already_captured = (
                not force
                and prev is not None
                and prev.get("import_date") == imp_iso
                and prev.get("search_total") == total_str
            )

            if already_captured:
                emit(
                    BatchOutcome(
                        source_month=source_month,
                        agency=agency,
                        action="skipped_existing",
                        import_date=imp_iso,
                        row_count=int(prev.get("row_count", 0)),
                        total_amount=probe.search_total,
                    )
                )
            elif dry_run:
                emit(
                    BatchOutcome(
                        source_month=source_month,
                        agency=agency,
                        action="would_download",
                        import_date=imp_iso,
                        row_count=0,
                        total_amount=probe.search_total,
                    )
                )
            else:
                agencies_to_fetch.append(agency)

        if not agencies_to_fetch:
            continue

        pulled_at_utc = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

        # Bandwidth & server-load optimization:
        # - If 2+ agencies need fetching in this month (backfill), pull 1 combined CSV
        #   from all_probe and partition locally by Agency.
        # - If only 1 agency needs fetching (monthly incremental), pull only that agency's CSV.
        rows_by_agency: dict[str, list[dict[str, str]]] = defaultdict(list)
        if len(agencies_to_fetch) > 1 or preloaded_all_rows is not None:
            combined_rows = (
                preloaded_all_rows
                if preloaded_all_rows is not None
                else client.export_csv(all_probe)
            )
            for row in combined_rows:
                ag_name = (row.get("Agency") or "").strip()
                if ag_name in agencies_to_fetch:
                    rows_by_agency[ag_name].append(row)
        else:
            only_agency = agencies_to_fetch[0]
            rows_by_agency[only_agency] = client.export_csv(probes[only_agency])

        for agency in agencies_to_fetch:
            probe = probes[agency]
            imp_dt = probe.primary_import_date
            imp_iso = imp_dt.isoformat() if imp_dt else None
            rows = rows_by_agency.get(agency, [])

            table, actual_total = rows_to_arrow_table(
                rows=rows,
                source_month=source_month,
                import_date=imp_dt,
                pulled_at_utc=pulled_at_utc,
            )

            if probe.search_total is not None and actual_total != probe.search_total:
                raise ValueError(
                    f"Reconciliation mismatch for {source_month} ({agency}): "
                    f"CSV total ${actual_total:,.2f} != page total ${probe.search_total:,.2f}"
                )

            key = f"{source_month}|{agency}"
            pending_batches.append((source_month, agency, table))
            manifest[key] = {
                "source_month": source_month,
                "agency": agency,
                "import_date": imp_iso,
                "search_total": str(actual_total),
                "row_count": table.num_rows,
                "pulled_at_utc": pulled_at_utc.isoformat(),
            }
            emit(
                BatchOutcome(
                    source_month=source_month,
                    agency=agency,
                    action="downloaded",
                    import_date=imp_iso,
                    row_count=table.num_rows,
                    total_amount=actual_total,
                )
            )

        months_since_checkpoint += 1
        if checkpoint_every > 0 and months_since_checkpoint >= checkpoint_every:
            flush_checkpoint()

    flush_checkpoint()
    return outcomes
