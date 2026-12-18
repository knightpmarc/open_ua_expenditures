# Open UA Expenditures Collector

Polite, rate-limited incremental collector for the University of Alabama Open Expenditures portal ([open.ua.edu](https://open.ua.edu/)) that captures `EXPENDITURES_IMPORT_DATE` alongside every transaction and stores the cleaned dataset locally as a Zstd-compressed Parquet file.

See [CODEBASE_TRACKER.md](CODEBASE_TRACKER.md) for the detailed retrieval protocol, module breakdown, security controls, and at-a-glance changelog.

## Why Rolling Lookback + `import_date` Tracking Is Required

Empirical analysis of 2024–2026 data on `open.ua.edu` shows two distinct agencies loading on different monthly schedules:

| Agency | Typical Monthly Volume | Import Schedule (Central Time) | Behavior |
|---|---|---|---|
| `THE UNIVERSITY OF ALABAMA` | ~18,000–31,000 rows/mo | **1st of following month** (~3:15 AM) | Primary monthly batch |
| `UA SYSTEM OFFICE` | ~300–650 rows/mo | **19th–28th of following month** (~8:00–11:30 AM) | **Appends new records** (contiguous `EXPENDITURES_SEQ`, zero overwrites) |

Because `open.ua.edu` only filters on transaction `Date` (not `EXPENDITURES_IMPORT_DATE`) and omits `EXPENDITURES_IMPORT_DATE` from CSV downloads, a naive single-month pull on the 1st of the month misses `UA SYSTEM OFFICE` for every month.

This collector solves both problems cleanly:
1. **Expanded rolling lookback window** (default: prior **3 completed calendar months**).
2. **Minimal-traffic agency probing** reuses a single initial ViewState, short-circuits `UA SYSTEM OFFICE` when `THE UNIVERSITY OF ALABAMA` already accounts for 100% of a month's total, and auto-discovers any future new agency.
3. **Unseen-import incremental download** skips `(source_month, agency)` batches whose `(import_date, search_total)` are already recorded in `data/manifest.json`, pulls **1 combined CSV** when multiple agencies need fetching (backfill), or **1 agency CSV** when only one agency is new (monthly incremental).
4. **Polite pacing & resumable checkpointing** enforces single-threaded requests with a configurable delay (`--delay`, default `1.5s`, floor `0.5s`) plus jitter, exponential backoff on transient errors, and periodic atomic Parquet/manifest checkpoints (`--checkpoint-every 6`).

## Usage

```powershell
# Default incremental run (scans prior 3 completed calendar months)
$env:PYTHONPATH = "src"
python -m open_ua.cli

# Preview live import dates without downloading
python -m open_ua.cli --dry-run

# Polite historical backfill (e.g., 2024 through 2026 YTD)
python -m open_ua.cli --start-month 2024-01 --end-month 2026-11 --delay 1.5 --checkpoint-every 6

# Custom output file
python -m open_ua.cli --output path/to/ua_expenditures.parquet
```

## Parquet Schema

| Column | Arrow Type | Source |
|---|---|---|
| `transaction_date` | `date32` | CSV `Date` |
| `payee` | `string` | CSV `Payee` |
| `category` | `string` | CSV `Category` |
| `agency` | `string` | CSV `Agency` |
| `funding_source` | `string` | CSV `Funding Source` |
| `transaction_number` | `string` | CSV `Transaction Number` |
| `po_number` | `string` | CSV `PO Number` |
| `check_number` | `string` | CSV `Check #` |
| `check_amount` | `decimal128(14, 2)` | CSV `Check Amount` |
| `fiscal_year` | `int16` | CSV `Fiscal Year` |
| `fiscal_period` | `int8` | CSV `Fiscal Period` |
| `import_date` | `timestamp[ms]` | HTML GridView `EXPENDITURES_IMPORT_DATE` (CT) |
| `source_month` | `string` | Query month (`YYYY-MM`) |
| `pulled_at_utc` | `timestamp[ms, tz=UTC]` | Local capture timestamp (UTC) |

## Public Repository & Data Hygiene

* Raw output files (`data/`, `*.parquet`, `*.csv`, `manifest.json`) are gitignored because expenditure records include public employee payroll names and amounts that should not be persisted in public Git history.
* Requests are strictly sequential and rate-limited to avoid overloading a public university web application.

## Scheduling Recommendation

Schedule `python -m open_ua.cli` on the **1st of each month at 08:00 AM Central Time** (well after the 3:15 AM CT import):
- Picks up month *M − 1* for `THE UNIVERSITY OF ALABAMA`.
- Picks up month *M − 2*'s mid-month `UA SYSTEM OFFICE` batch (arrived ~19th–28th).
- Monitors month *M − 3* for any delayed fiscal-year-end loads.
