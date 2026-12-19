# Codebase Tracker & Change Log

> **AGENT & CONTRIBUTOR MAINTENANCE INSTRUCTIONS (REQUIRED)**
>
> Whenever you modify any file under `src/`, `tests/`, `pyproject.toml`, or workflow/scheduling configs, you **MUST** update this file in the same change before committing:
> 1. **Update Technical Sections** below if retrieval flow, CLI flags, Parquet schema, rate-limiting behavior, or security safeguards changed.
> 2. **Prepend a New Row** to the **Quick At-a-Glance Change Log Summary** table at the bottom of this file with:
>    - Date (`YYYY-MM-DD`)
>    - Commit hash (use `pending` before committing, or update with the short SHA in the commit/amend, plus version tag if bumped)
>    - Scope / primary files touched
>    - A concise 1-sentence commit summary describing *what* changed and *why*
> 3. **Never paste real employee names, raw payroll rows, local machine paths, or secrets** into this document.

---

## 1. What the Code Does (Module Overview)

This project incrementally retrieves public expenditure records from the University of Alabama Open Expenditures portal (`https://open.ua.edu/`), enriches every record with its server-side `EXPENDITURES_IMPORT_DATE`, reconciles exported sums to the exact penny against the portal's displayed totals, and stores the normalized dataset locally as a Zstd-compressed Parquet file.

| File | Responsibility |
|---|---|
| `src/open_ua/client.py` | Hardened, single-threaded, rate-limited HTTP client (`OpenUAClient`), ASP.NET WebForms ViewState caching & form payload builder, HTML GridView hidden-column parser (`EXPENDITURES_IMPORT_DATE`, `EXPENDITURES_SEQ`, `Search Total`), and malformed-CSV sanitizer (`clean_exported_csv`). |
| `src/open_ua/pipeline.py` | Rolling lookback window calculator (`iter_months`), short-circuit agency discovery & unknown-agency auto-detection (`_discover_month_probes`), unseen `(source_month, agency, import_date, search_total)` diffing against `manifest.json`, combined-vs-single CSV fetch selector, Arrow schema enforcement, penny-exact reconciliation, periodic checkpointing, and atomic Parquet upserts (`merge_and_write_parquet`). |
| `src/open_ua/cli.py` | Command-line entrypoint (`open-ua-fetch` / `python -m open_ua.cli`) exposing `--output`, `--manifest`, `--lookback-months`, `--start-month`, `--end-month`, `--delay`, `--checkpoint-every`, `--dry-run`, and `--force`. |
| `tests/test_parsing.py` | Unit tests for currency/date parsing, CSV edge cleaning, month-boundary rollover, HTTPS URL validation, rate-limit floor enforcement, and multi-agency Parquet upsert idempotency. |
| `data/ua_expenditures.parquet` *(gitignored)* | Consolidated local Zstd-compressed Parquet table sorted by `(source_month, transaction_date, agency, payee)`. |
| `data/manifest.json` *(gitignored)* | Lightweight JSON state tracking captured `(source_month, agency)` keys, `import_date`, `search_total`, `row_count`, and `pulled_at_utc`. |
| `ua_expenditures_eda.ipynb` *(gitignored)* | Local interactive EDA Jupyter notebook filtered to `THE UNIVERSITY OF ALABAMA` (Plotly visuals, high-contrast B&W ITables & styled tables, complete FY2024–FY2027 YoY comparisons, and official UA exempt pay-range analysis). |
| `dashboard/` & `build_dashboard.py` *(gitignored)* | Multi-page theme-separated HTML dashboard (`index.html`, `payroll.html`, `operations.html`, `capital.html`, `overhead.html`, `transactions.html`) generated from `data/ua_expenditures.parquet` for `THE UNIVERSITY OF ALABAMA` with `clean_payee` normalization. |
| `ROADMAP.md` | Agent-resumable analytics & ML roadmap tracking Phase 0 (complete) through Phases 1–4 (transaction-basket clustering, wrong-category detection, Isolation Forest outlier scoring, and anonymized GitHub dashboard publication). |

---

## 2. How the File Is Retrieved (End-to-End Wire Protocol)

`https://open.ua.edu/` is a stateless ASP.NET 4.0 WebForms application (`Expenditures.aspx`) with no CAPTCHA, no authentication, and no session cookies required. Two agencies publish on different schedules:

* **`THE UNIVERSITY OF ALABAMA`**: imports on the **1st of the following month** (~3:15 AM Central Time).
* **`UA SYSTEM OFFICE`**: appends additional records (contiguous `EXPENDITURES_SEQ`, zero overwrites) on the **19th–28th of the following month** (~8:00–11:30 AM Central Time).

### Per-Run Execution Flow

1. **Initial ViewState Bootstrap (1 request per run):**
   - `GET https://open.ua.edu/` fetches `__VIEWSTATE`, `__VIEWSTATEGENERATOR`, `__VIEWSTATEENCRYPTED`, and `__PREVIOUSPAGE`. This stateless initial HTML is cached in memory and reused across searches (refreshed automatically if a POST ever fails).
2. **Month Window Selection:**
   - Default monthly mode scans the prior **3 completed calendar months** (`--lookback-months 3`) so month *M − 1* captures `THE UNIVERSITY OF ALABAMA`, month *M − 2* captures `UA SYSTEM OFFICE`'s mid-month load, and month *M − 3* catches delayed fiscal-year-end imports.
   - Backfill mode (`--start-month YYYY-MM --end-month YYYY-MM`) iterates month-by-month chronologically.
3. **Minimal-Traffic Agency Probing (per month):**
   - `POST https://open.ua.edu/` with `btnSearch=Search`, `ddlCategory=ALL`, `ccddCategory_ClientState=ALL:::All Categories`, `Date=MM/01/YYYY`, `Date2=MM/DD/YYYY`, `Agency=""` → reads the authoritative unfiltered `Search Total`. If `ExpendituresGridView$ctl01$btnExport2` is absent, the month is empty and skipped immediately.
   - `POST https://open.ua.edu/` filtered by `Agency="THE UNIVERSITY OF ALABAMA"` → reads `EXPENDITURES_IMPORT_DATE` (from `<td class="hiddencol">`) and agency `Search Total`.
   - **Short-circuit:** If `THE UNIVERSITY OF ALABAMA`'s total already equals the unfiltered monthly total, `UA SYSTEM OFFICE` is skipped without making an extra HTTP call.
   - Otherwise, `POST https://open.ua.edu/` filtered by `Agency="UA SYSTEM OFFICE"` → reads its `EXPENDITURES_IMPORT_DATE` and `Search Total`.
   - **Unknown-agency safeguard:** If the sum of known agency totals still does not equal the unfiltered total, the client downloads the unfiltered CSV once to auto-discover any new agency name and probes it for its `EXPENDITURES_IMPORT_DATE`.
4. **Incremental Skip vs. Export Decision:**
   - Each `(source_month, agency)` is compared against `data/manifest.json`. If both `import_date` and `search_total` match (and `--force` is not set), CSV download is skipped.
   - **If 2+ agencies need downloading in the same month** (typical backfill): issues **1 combined CSV export** (`POST` with `ExpendituresGridView$ctl01$btnExport2=Export to CSV` using the unfiltered search ViewState), splits rows locally by `Agency`, and attaches each agency's exact `import_date`.
   - **If only 1 agency needs downloading** (typical monthly incremental run when `UA SYSTEM OFFICE` arrives mid-month): issues **1 agency-filtered CSV export** so only that agency's rows (~100 KB) are transferred.
5. **CSV Cleaning, Reconciliation & Atomic Parquet Write:**
   - Strips the server's malformed leading column comma, trailing row comma, and trailing lone `,` footer line.
   - Casts columns to strict Arrow types (`date32`, `decimal128(14, 2)`, `int16`, `int8`, `timestamp[ms]`, `timestamp[ms, tz=UTC]`) and asserts `sum(check_amount) == Search Total` to the exact penny.
   - Flushes every `--checkpoint-every` months (default `6`) via atomic `.tmp` + `os.replace()` writes to `data/ua_expenditures.parquet` and `data/manifest.json`, making long backfills cleanly resumable.

---

## 3. Security & Traffic Controls

* **Strict HTTPS & TLS Verification:** `validate_https_url()` rejects non-HTTPS URLs (`http://`, `file://`) and `OpenUAClient` uses `ssl.create_default_context()`.
* **Bounded Response Size:** Caps individual HTTP responses at 100 MiB to guard against memory exhaustion.
* **Single-Threaded Polite Pacing:** Enforces a minimum delay between every HTTP request (`--delay`, default `1.5s`, hard floor `0.5s`) plus random jitter (`0.0–0.4s`), with exponential backoff on HTTP `429`/`5xx` and transient network errors.
* **Payroll PII Exclusion:** `.gitignore` ignores `data/`, `*.parquet`, `*.csv`, `manifest.json`, `ua_expenditures_eda.ipynb`, `*.ipynb`, `.ipynb_checkpoints/`, `dashboard/`, `*.html`, and `build_dashboard.py` so employee payroll names and amounts (including executed notebook and HTML dashboard outputs) are never committed to a public repository.

---

## 4. Quick At-a-Glance Change Log Summary

| Date | Commit / Version | Files Changed | Summary |
|---|---|---|---|
| 2026-12-18 | `pending` | `ROADMAP.md`, `CODEBASE_TRACKER.md` | Added agent-resumable `ROADMAP.md` documenting Phase 0 completion (`clean_payee` 1-digit `no_check` prefix cleanup + `dashboard/transactions.html` receipt/basket tab) and structured Phases 1–4 for clustering, category-misclassification detection, Isolation Forest, and anonymized dashboard publication. |
| 2026-12-18 | `pending` | `.gitignore`, `CODEBASE_TRACKER.md` | Added `dashboard/`, `*.html`, and `build_dashboard.py` to `.gitignore` alongside local notebooks until dashboard design & employee anonymization are finalized, and updated `CODEBASE_TRACKER.md`. |
| 2026-12-18 | `pending` | `.gitignore`, `CODEBASE_TRACKER.md` | Added `ua_expenditures_eda.ipynb`, `*.ipynb`, and `.ipynb_checkpoints/` to `.gitignore` to keep local payroll-profiling EDA notebooks out of git, and documented the local EDA notebook in `CODEBASE_TRACKER.md`. |
| 2026-12-18 | `initial` (`v0.2.0`) | `src/open_ua/*`, `tests/test_parsing.py`, `pyproject.toml`, `.gitignore`, `README.md`, `CODEBASE_TRACKER.md`, `AGENTS.md` | Initial repository commit: hardened HTTPS/TLS & response-size limits, single-threaded polite rate limiting + exponential backoff, ViewState caching + short-circuit agency probing + 1-CSV combined backfill + periodic checkpointing, `import_date` capture & atomic Zstd Parquet upsert, strict `.gitignore` for payroll PII, and agent codebase tracker. |
