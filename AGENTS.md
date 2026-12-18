# Agent Instructions

Before committing any code, test, packaging, or workflow changes in this repository:

1. **Update `CODEBASE_TRACKER.md`**:
   - Keep the architecture, retrieval wire protocol, schema, and security sections accurate whenever behavior changes.
   - Prepend a concise one-line entry to the **Quick At-a-Glance Change Log Summary** table in `CODEBASE_TRACKER.md` with the date, commit/version, files changed, and summary.
2. **Protect Public Repo Hygiene**:
   - Never commit `data/`, `*.parquet`, `*.csv`, `manifest.json`, real employee payroll records, local user paths, or credentials.
   - Keep HTTP requests single-threaded and politely rate-limited (`MIN_ALLOWED_DELAY_SECONDS >= 0.5`).
3. **Run Tests**:
   - Verify `python -m unittest discover -s tests -v` passes before committing.
