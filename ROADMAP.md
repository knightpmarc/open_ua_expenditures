# Analytics & ML Roadmap

> **How an Agent Should Resume This Work**
>
> 1. Read `AGENTS.md` and `CODEBASE_TRACKER.md` before making changes.
> 2. **Strict Privacy & Repo Hygiene:** Never commit `data/`, `*.parquet`, `*.csv`, `*.ipynb`, `dashboard/`, `*.html`, raw payroll rows, or real employee names to git. All exploratory ML notebooks (`ua_clustering_ml.ipynb`, etc.) are automatically ignored by `*.ipynb` in `.gitignore`.
> 3. **Analytical Scope:** Filter `data/ua_expenditures.parquet` strictly to `agency == "THE UNIVERSITY OF ALABAMA"` (exclude `UA SYSTEM OFFICE`). Complete 12-month fiscal years available: `FY2024`, `FY2025`, `FY2026`, plus `FY2027` YTD (`P01–P02`).
> 4. **Mandatory Payee Cleanup Invariant (Do Not Mutate Parquet):** 100.0% of non-payroll `check_number IS NULL` rows prepend a single 0–9 line-item index directly onto the merchant name (e.g., `0`–`9` followed immediately by merchant text). Always derive `clean_payee` in memory without modifying `data/ua_expenditures.parquet`:
>    ```python
>    is_prefixed = (df["category"] != "PAYROLL") & df["check_number"].isna() & df["payee"].notna() & df["payee"].str.match(r"^\d", na=False)
>    df["line_idx"] = np.where(is_prefixed, df["payee"].str[0], "")
>    df["clean_payee"] = np.where(is_prefixed, df["payee"].str[1:].str.strip(), df["payee"])
>    ```
> 5. Pick the first unchecked phase below, execute it iteratively, verify outputs, check off completed boxes, and prepend a change-log row to `CODEBASE_TRACKER.md` before committing tracked files.

---

## Phase 0 — Data Hygiene & Transaction-Basket Dashboard Tab *(Complete)*

- [x] Backfill `2023-10` through `2023-12` so `FY2024` has complete `12/12` fiscal periods alongside `FY2025` and `FY2026`.
- [x] Apply the deterministic `no_check` 1-digit line-prefix strip (`clean_payee`) in memory across `build_dashboard.py` and `ua_expenditures_eda.ipynb` (collapsing ~58.4K duplicate non-payroll vendor fragments while leaving check-bearing vendors and payroll untouched).
- [x] Add the interactive **`Transactions` (`dashboard/transactions.html`)** tab showing total spend per `transaction_number`, basket size distributions (`1` to `10` lines), a `12 × 12` category co-occurrence heatmap, top multi-category bundles YoY, and a click-to-inspect **Line-Item Receipt Drawer**.
- [x] Enforce high-contrast black-and-white table styling across both the multi-page dashboard and the EDA notebook.

---

## Phase 1 — Transaction-Basket Archetype Clustering (`transaction_number` Level) *(Next)*

**Goal:** Unsupervised clustering of non-payroll `transaction_number` baskets to uncover recurring spending archetypes (what categories and cleaned vendors naturally group together) and track each archetype YoY across `FY2024`–`FY2026`.

- [ ] **Install ML dependencies:** `python -m pip install scikit-learn scipy` (not yet installed in the environment).
- [ ] **Create gitignored notebook:** `ua_clustering_ml.ipynb` (high-contrast B&W tables + interactive Plotly visuals).
- [ ] **Build basket-level feature matrix** (start with the ~88.2K non-payroll multi-row `transaction_number`s; evaluate extending to all ~394K non-payroll txns):
  - **Cleaned vendor text:** `TfidfVectorizer(ngram_range=(1, 2), min_df=5, max_features=5000)` over normalized `clean_payee` tokens concatenated per `transaction_number` (add a secondary stemmer/normalizer stripping trailing store numbers like `#0877` or transaction IDs for ML features while keeping exact `clean_payee` for display).
  - **Category spend-share vector:** 12 columns representing each non-payroll category's share of `abs(amount)` within the `transaction_number`.
  - **Structural numeric features (scaled):** `log10(1 + abs(total_spend))`, `line_count`, `n_categories`, `n_unique_vendors`, `has_check`, `has_po`, `has_credit_line`.
- [ ] **Dimensionality reduction & clustering:**
  - Fit `TruncatedSVD(n_components=30)` on the sparse vendor TF-IDF block, concatenate with scaled category shares + structural features.
  - Run `MiniBatchKMeans` across `k in [8, 10, 12, 14, 16, 18]`; evaluate silhouette score (sampled) + inertia elbow + cluster interpretability to select optimal `k`.
- [ ] **Deliverables & Acceptance Criteria:**
  - Cluster profile table (high-contrast B&W) showing each cluster's size (`txns`, `rows`, total `$`), top 3 categories, top 5 defining vendors, and `FY2024 → FY2025 → FY2026` YoY trend.
  - 2D interactive Plotly cluster map (`TruncatedSVD` / projection) + Cluster × Category heatmap.
  - Save cluster assignments locally to `data/txn_clusters.parquet` *(gitignored)* keyed by `transaction_number` for Phase 2 & Phase 3.

---

## Phase 2 — Wrong-Category Detection (Out-of-Fold Category Disagreement)

**Goal:** Identify individual non-payroll line items that appear to be coded to the wrong expenditure category—producing both an anomaly confidence score and a **suggested target category**.

- [ ] **Train 5-fold Stratified Out-of-Fold Classifier** on non-payroll rows (`category` as target, 12 classes):
  - Model: `LogisticRegression(max_iter=1000, C=2.0)` or calibrated `LinearSVC` on sparse `TF-IDF(clean_payee)` (word + char n-grams) + `log10(1 + abs(amount))` + `has_check` + `has_po` + Phase 1 `basket_cluster_id` + sibling categories present in the same `transaction_number` (excluding the row's own category label to prevent leakage).
- [ ] **Score & rank misclassification candidates:**
  - Compute out-of-fold `p_recorded = P(y = recorded_category)` and `p_top = max_c P(y = c)` with `suggested_category = argmax_c P(y = c)`.
  - Flag high-confidence disagreements: `suggested_category != recorded_category`, `p_recorded < 0.05`, and `p_top > 0.85`.
- [ ] **Handle multi-category marketplace vendors explicitly:**
  - Measure per-vendor Shannon category entropy (`H(category | clean_payee)`) so broad marketplaces (e.g., general retail / online marketplaces that legitimately span `SUPPLIES`, `MEETINGS AND CONFERENCES`, `MAINTENANCE AND REPAIR`, etc.) are tagged separately from single-purpose vendors (e.g., airlines, hotels, utilities) to keep precision high.
- [ ] **Deliverables & Acceptance Criteria:**
  - Confusion matrix (`Recorded Category × Model-Predicted Category`) highlighting the highest-volume cross-coding pairs.
  - Interactive searchable top-500 Wrong-Category Audit Table (`date`, `transaction_number`, `clean_payee`, `amount`, `recorded_category`, `suggested_category`, `p_recorded`, `p_suggested`, `vendor_entropy`).
  - Save row-level disagreement scores locally to `data/category_audit_scores.parquet` *(gitignored)*.

---

## Phase 3 — Structural & Amount Anomaly Layer (`IsolationForest`)

**Goal:** Complement Phase 2's category-disagreement detector with an unsupervised `IsolationForest` that detects unusual amounts, rare vendor-basket combinations, and structural outliers inside each `(category, cluster)` peer group.

- [ ] **Engineer peer-relative features per non-payroll row:**
  - `log10(1 + abs(amount))` and robust z-score of `amount` relative to both `(category)` and `(clean_payee)` history.
  - Euclidean distance to the Phase 1 `basket_cluster` centroid.
  - `basket_line_count`, `basket_n_categories`, `is_negative`, `vendor_category_entropy`, `vendor_total_txn_count` (flags one-off high-dollar payees).
- [ ] **Fit `IsolationForest(contamination=0.01, random_state=42)`** per category (or `(category, cluster)` for high-volume categories).
- [ ] **Build Unified Ranked Audit Queue:**
  - Combine Phase 2 (`category_disagreement_score`) + Phase 3 (`isolation_forest_anomaly_score`) into a two-axis scatter plot and a prioritized top-250 review queue separating:
    1. *Likely Miscoded Category* (high Phase 2 disagreement, low vendor entropy)
    2. *Amount / Structural Outlier* (high Phase 3 Isolation Forest score inside expected category)
    3. *Compound Anomaly* (flagged by both models)

---

## Phase 4 — Dashboard Promotion & GitHub Publication / Anonymization

**Goal:** Integrate approved ML outputs into the multi-page HTML dashboard and prepare a sanitized, employee-anonymized build safe for public GitHub publishing.

- [ ] **Wire ML views into `dashboard/transactions.html`** (via `build_dashboard.py`):
  - Add a **Spending Archetypes (Clusters)** sub-view showing cluster YoY trends, top vendors, and category profiles.
  - Add an **Audit Flags** sub-view surfacing top wrong-category candidates and Isolation Forest outliers (with click-to-open Receipt Drawer).
- [ ] **Add `--anonymize` mode to `build_dashboard.py`:**
  - Strip or irreversibly tokenize employee names from `dashboard/payroll.html` / `assets/data_payroll.js` (keep aggregate official UA exempt pay-range distributions, monthly payroll cadence, retention bridge, and optionally anonymized `EMP-0001` IDs without real names).
  - Verify zero real employee names appear anywhere in the generated `dashboard/` directory (`grep` / automated Python hygiene check).
- [ ] **Finalize publication layout:**
  - Once approved by the user, move `build_dashboard.py` (and optionally the anonymized `dashboard/` build for GitHub Pages) out of `.gitignore`, add unit tests for the anonymization safeguard, and update `CODEBASE_TRACKER.md`.
