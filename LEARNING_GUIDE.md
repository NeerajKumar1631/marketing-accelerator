# Learning Guide: Marketing Campaign Intelligence & GenAI Copy Studio on Databricks

This guide grows by one section per step. Each section has:
**Why this step → Concepts → Do it → What you should see → Common errors → Questions a tutor may ask you.**

| Step | Topic | Status |
|---|---|---|
| 0 | Free Edition sign-up and workspace tour | ✅ done |
| 1 | Config + synthetic data generator | ✅ done |
| 2 | Deep clone + data exploration | ✅ done |
| 3 | Silver layer (clean, dedup, flatten the MAP) | ✅ done |
| 4 | Gold tables, comments, `reconcile.sql` | ✅ done |
| 5 | AI feedback enrichment (sentiment + themes) | ✅ done |
| 6 | Copy Studio: `ai_query` + guardrails + compliance | ✅ done |
| 7 | Genie space | ✅ done |
| 8 | Streamlit app: pages 1–2 | ✅ done |
| 9 | Pages 3–4, Demo Mode, white-label | ✅ done |
| 10 | Asset Bundle + Git + Jobs (everything as code) | ▶ now |
| 11 | Demo script, video, brief, runbook | next |
| 12 | Industry-level extensions | |

---

## The big picture (read once)

```
  source tables          working schema (your project)                         consumers
 ┌──────────────┐     ┌──────────────────────────────────────────────┐     ┌──────────────────┐
 │ events (MAP) │     │ BRONZE        SILVER          GOLD            │     │ Streamlit App    │
 │ campaigns    │──►  │ deep clone ─► cleaned,     ─► funnel, trend,  │ ──► │  (4 pages)       │
 │ contacts     │     │ of source     flattened       leaderboard,    │     │ Genie space      │
 │ raw_feedbacks│     │               events          AI feedback,    │     │ reconcile.sql    │
 │ raw_issues   │     │                               copy variants   │     │ Demo video       │
 └──────────────┘     └──────────────────────────────────────────────┘     └──────────────────┘
        all governed by Unity Catalog · computed on serverless · shipped as an Asset Bundle
```

**Medallion architecture** = Bronze (raw copy) → Silver (clean, typed) → Gold (business-ready numbers).
The app and Genie only ever read Gold. That keeps them fast and makes every number traceable.

---

## Step 0 · Free Edition sign-up and workspace tour

### Why
You need a Databricks workspace. **Free Edition** is free forever, uses serverless compute (no clusters to
manage), and includes Unity Catalog, AI Functions, Genie and Databricks Apps: everything this project needs.

### Do it
1. Go to **databricks.com/learn/free-edition** and sign up (Google account or email).
2. Once you're in the workspace, find each of these in the left sidebar. Click each one and look around for a minute:

| Sidebar item | What it is | You'll use it in |
|---|---|---|
| **Workspace** | Your files: notebooks, folders, Git folders | every step |
| **Catalog** | Catalog Explorer: browse catalogs → schemas → tables, see columns, sample data, lineage, permissions | every step |
| **SQL Editor** | Write and run SQL against a **SQL warehouse** | Steps 2, 4, 5 |
| **SQL Warehouses** (under SQL / Compute) | The serverless engine that runs SQL for the editor, Genie and your app | Steps 4, 7, 8 |
| **Jobs & Pipelines** | Schedule notebooks as jobs | Step 10 |
| **Serving** | Model endpoints, including ready-made LLMs (Foundation Models) | Steps 5–6 |
| **Genie** | Chat-with-your-data spaces | Step 7 |
| **Apps** (under Compute, or **+ New → App**) | Host your Streamlit app | Steps 8–10 |

3. Open **SQL Editor**, make sure a warehouse is selected at the top (Free Edition creates a Serverless Starter Warehouse), type `SELECT 1` and click **Run**.
4. Open **Serving** and write down the name of one chat model that starts with `databricks-`, for example
   `databricks-meta-llama-3-3-70b-instruct`. If it differs, put that name into `LLM_ENDPOINT` in `src/00_config.py`.

### What you should see
`SELECT 1` returns one row with `1`. Serving shows a list of Foundation Model endpoints.

### Questions a tutor may ask
- *What is serverless compute?* Databricks runs and scales the machines for you; you don't create clusters, and you pay (in a paid workspace) only while queries run.
- *SQL warehouse vs notebook compute?* A warehouse is tuned for SQL from the editor, dashboards, Genie and apps. Notebook compute runs Python/PySpark and SQL in notebooks. Both read the same Unity Catalog tables.

---

## Step 1 · Config + synthetic data generator

### Why
The assignment's source data (`partner_demo_catalog.default.*`) isn't available to you, so we generate realistic
data with **the same tables and columns**, plus a built-in story (5 weak campaigns, 5 star campaigns) so the
dashboards and AI have something meaningful to find. In a real job you'd copy from an email platform
(Salesforce Marketing Cloud, Braze, HubSpot); the rest of the project would be the same.

### Concepts

**Unity Catalog: the 3-level namespace**
```
marketing_accel            ← catalog   (one per project/environment)
 ├── source                ← schema    (read-only synthetic "client" data)
 │    ├── events           ← table
 │    ├── campaigns
 │    ├── contacts
 │    ├── raw_feedbacks
 │    ├── raw_feedbacks_labels   (answer key for AI evaluation)
 │    └── raw_issues
 └── marketing             ← schema    (everything YOU build, from Step 2 on)
```
Full table name: `marketing_accel.source.events`. Permissions (`GRANT SELECT ...`), comments and lineage are all
attached to these objects.

**Delta Lake**: the table format behind every Databricks table. It adds to plain Parquet files: ACID
transactions (no half-written tables), **time travel** (`SELECT * FROM t VERSION AS OF 3`), schema enforcement,
`MERGE`, and `CLONE`.

**PySpark DataFrame**: a table you transform with Python. It is **lazy**: `withColumn`, `join` and `where` only
build a plan; Spark runs it when an *action* (`display`, `count`, `saveAsTable`) needs a result, and optimises
the whole plan at once.

**MAP column**: `metadata MAP<STRING,STRING>` stores key→value pairs that differ per event type
(`{"device":"mobile","email_client":"Gmail"}` for an open, `{"bounce_type":"hard"}` for a bounce). It's
"semi-structured" data, one of the capabilities assessed for Assignment 8.

**Deterministic data**: we use hashing (`xxhash64` of the row's keys + a salt) instead of `rand()`, so the data is
identical on every run. That makes your KPIs, `reconcile.sql`, demo video and Demo Mode reproducible.

### Do it
1. In **Workspace**, open your home folder (Workspace → Users → your email). Click the **⋮** menu (or right-click) →
   **Create → Folder** → name it `marketing-accelerator`. Inside it, create a folder `src`.
2. Open `src`, click **⋮ → Import**, choose **File**, and drag in both files from this project:
   `src/00_config.py` and `src/01_generate_synthetic_data.py`. They become notebooks named `00_config` and
   `01_generate_synthetic_data`. (The first line `# Databricks notebook source` tells Databricks they're notebooks.)
3. Open `00_config`. Check `LLM_ENDPOINT` matches what you saw on the Serving page.
4. Open `01_generate_synthetic_data`. Top right: **Connect → Serverless**. Then click **Run all**.
5. Read each markdown cell as it runs. It takes about 1–3 minutes.
6. Open **Catalog** → `marketing_accel` → `source` and click `events`. Look at the **Columns**, **Sample Data**
   and **Details** tabs. Find the table comment you wrote.

### What you should see
- `00_config` prints `✅ Config loaded | source = marketing_accel.source | work = marketing_accel.marketing ...`
- The save cell prints row counts close to:

| Table | Rows |
|---|---|
| contacts | 20,000 |
| campaigns | 100 |
| events | ~216,000 (anything 200k–235k is fine) |
| raw_feedbacks | 118 |
| raw_feedbacks_labels | 118 |
| raw_issues | 75 |

- Event counts roughly: sent ~94k · delivered ~88k · opened ~24k · bounced ~5k · clicked ~3.4k · unsubscribed ~600 · spam_report ~100
- `✅ All checks passed.`
- The "weakest campaigns" table lists **CMP-0007, CMP-0023, CMP-0042, CMP-0058, CMP-0081** at the top, with spammy subject lines.
- The MAP-keys table shows different keys for each event type (e.g. `clicked` has `ab_variant, device, email_client, link_id`).

### Common errors
| Message | Fix |
|---|---|
| `⚠️ Could not create catalog 'marketing_accel'... Using 'workspace' instead.` | Not an error. Your tables go in `workspace.source.*` and `workspace.marketing.*`. Use that catalog name wherever this guide says `marketing_accel`. |
| `Notebook not found: ./00_config` | Both notebooks must be in the **same folder** and the config one must be named exactly `00_config`. |
| `AssertionError: Funnel is not monotonic!` | Shouldn't happen. Send me the printed `counts` dictionary. |
| Cell stuck on "Waiting for compute" | Free Edition serverless can take ~1 minute to start the first time. |

### Questions a tutor may ask (and good answers)
1. **Why a separate `source` and `marketing` schema?** Golden rule 1: never modify source data. Raw data stays
   untouched and auditable; all derived work is in a schema you own, so it can be rebuilt any time.
2. **Why hashing instead of `rand(seed)`?** `rand(seed)` depends on partitioning, which can differ between runs.
   A hash of the row's own keys always gives the same value, so outputs are reproducible.
3. **Why a MAP column rather than a column per attribute?** Each event type has different attributes. A MAP
   handles that without a wide, mostly-null table, and new keys need no schema change. In Silver we'll **flatten**
   the keys we use often into real columns for speed and clarity.
4. **What is lazy evaluation and why does it matter?** Transformations only build a plan; Spark optimises the whole
   plan (e.g. pushes filters down, prunes columns) before running it on an action.
5. **What's a managed table?** Unity Catalog manages both metadata and files; `DROP TABLE` removes both. An
   *external* table points at files in your own cloud storage path.
6. **Why keep an answer key (`raw_feedbacks_labels`)?** To *measure* the accuracy of the AI in Step 5. In industry
   you never ship LLM output you haven't evaluated.

### ✋ Report back to me
Paste: (1) the printed row counts, (2) the event counts table, (3) the top 5 of the weakest-campaigns table, and
(4) any error messages. Then we do **Step 2: Deep clone + data exploration**.

---

## Step 2 · Deep clone + data exploration (Bronze layer)

### Why
The PDF's golden rule 1 says *"Read from source, write only to your schema"*. So first we make our own copy of
the data (**Bronze**), then we explore it until we really understand it. Every design decision later on (KPI
formulas, Copy Studio segments, which MAP keys to flatten) comes from what you find here. This matches PDF Day 1:
*"starter SQL, data exploration"*.

### Concepts
| Concept | One-line meaning |
|---|---|
| **Bronze layer** | Raw data exactly as received. Never edited by hand; rebuilt from source any time. |
| **DEEP CLONE** | A full, independent copy of a Delta table (data files + schema + properties). Re-runs copy only new files. |
| **SHALLOW CLONE** | A copy that only *points* at the source's files: instant, but breaks if the source files are removed. |
| **Delta history** | Every write is a numbered version: `DESCRIBE HISTORY t`. |
| **Time travel** | Read an old version: `SELECT * FROM t VERSION AS OF 3` (or `TIMESTAMP AS OF '...'`). |
| **RESTORE** | Roll a table back to an old version: the "undo button" for data. |
| **Lineage** | Unity Catalog automatically records which table was built from which (Catalog → table → Lineage tab). |
| **MAP functions** | `metadata['device']`, `map_keys`, `explode` turn semi-structured data into answers. |
| **Window function** | `SUM(x) OVER (...)`: calculates across rows without collapsing them (percent of total, rolling averages). |
| **LEFT ANTI JOIN** | Keeps the left rows that have *no* match on the right: the standard way to find orphans. |
| **Data-quality rule** | A query that must return 0 (duplicates, nulls, orphans, impossible sequences). |

### Do it
1. Download `02_clone_and_explore.py` and import it into the **same `src` folder** as `00_config`
   (Workspace → your folder → `src` → ⋮ → Import → File).
2. Open it, **Connect → Serverless**, then run it **one cell at a time** with **Shift + Enter**. Read each
   result before moving on: the exploration is the point of this step.
3. At the "daily chart" cell, make your first visualization: click **+** above the result → **Visualization** →
   **Line**, X = `day`, Y = `events`, group by `event_type`, then **Save**.
4. Open **Catalog** → your catalog → `marketing` → `bronze_events` → **Lineage** tab. You should see `source.events` as the upstream table.
5. Fill in the **📝 Your findings** cell at the bottom (double-click to edit).
6. Read `docs/kpi_definitions.md`. These are the exact formulas we'll use from Step 4 on. Check that they make sense to you.

### What you should see
- 5 bronze tables with the **same row counts** as Step 1: `bronze_events`, `bronze_campaigns`,
  `bronze_contacts`, `bronze_raw_feedbacks`, `bronze_raw_issues`.
- Time-travel cell: `100 → 99 (after the mistake) → time travel shows 100 → after RESTORE 100`.
- History shows `CREATE OR REPLACE TABLE ... CLONE`, then `DELETE`, then `RESTORE`.
- Q2: max events per contact and campaign = 1 for every type.
- Data covers about 3 months (Sep 1 → late Nov 2026).
- Feedback: 0 orphans; the campaigns with the most feedback are the 5 weak ones (8 comments each).
- Device split around 55% mobile / 35% desktop / 10% tablet.
- A/B: variant B open rate a few points higher than A.
- Data-quality row: **all zeros**.
- Last cell: `✅ Step 2 complete`.

### Common errors
| Message | Fix |
|---|---|
| `TABLE_OR_VIEW_NOT_FOUND: bronze_events` in a SQL cell | You skipped section 0. Run the `USE CATALOG / USE SCHEMA` cell first (and again if the compute restarted). |
| `TABLE_OR_VIEW_NOT_FOUND: ...source.events` | Step 1 tables aren't in the catalog `00_config` resolved to. Run `00_config` alone and check what it prints. |
| `Notebook not found: ./00_config` | `02_...` must be in the same folder as `00_config`. |
| Chart option missing | Click the **+** next to the "Table" tab above the result, not the + in the toolbar. |

### Questions a tutor may ask (and good answers)
1. **Deep vs shallow clone: which would you use for a client's production backup?** Deep. It's independent of
   the source, so it survives the source being changed, vacuumed or deleted.
2. **How would you recover from someone running a bad `DELETE`?** `DESCRIBE HISTORY` to find the last good
   version, then `RESTORE TABLE t TO VERSION AS OF n`. Time travel only works while old files are kept
   (default 7 days, controlled by `VACUUM` and retention settings).
3. **Why count distinct contacts instead of events for opens?** Real platforms log repeat opens; counting
   events would inflate open rates. Distinct contacts gives "unique opens", the industry standard.
4. **Why is open rate divided by delivered, not sent?** Bounced emails never reached an inbox, so they can't be
   opened. Including them would punish a campaign for bad addresses instead of bad content.
5. **What is lineage good for?** Impact analysis ("what breaks if I change this table?"), debugging wrong numbers
   back to the source, and compliance audits. Unity Catalog captures it automatically for SQL and Spark.
6. **What's the risk of a MAP column?** No schema enforcement on keys: a typo like `devcie` silently returns NULL.
   That's why Silver flattens the important keys into real, typed, documented columns.

### ✋ Report back to me
Paste: (1) the bronze row counts, (2) the data-quality row (all zeros?), (3) your 📝 findings cell, and
(4) any errors. Then we do **Step 3: the Silver layer**.


---

## Step 3 · Silver layer (clean, validate, flatten)

### Why
Bronze is "what we received". Silver is "what we believe is true": deduplicated, validated, typed and
documented. Every KPI, AI step and app page from now on reads **only** Silver or Gold, never Bronze. This is the
PDF's "medallion gold tables" capability: you can't build trustworthy Gold without a clean Silver underneath.

### Tables you'll create
| Table | Grain (one row = …) | Built with |
|---|---|---|
| `silver_events` | one event | PySpark: window dedup, validation, MAP → columns |
| `silver_events_quarantine` | one rejected event + reason | PySpark |
| `silver_campaigns` | one campaign (+ subject-line features) | SQL CTAS |
| `silver_contacts` | one contact (PII tagged) | SQL CTAS |
| `silver_contact_campaign` | one contact × campaign that was sent | SQL pivot (conditional aggregation) |
| `silver_feedbacks`, `silver_issues` | one feedback / issue, cleaned text | SQL CTAS |

### Concepts
| Concept | One-line meaning |
|---|---|
| **Deduplication** | `row_number() OVER (PARTITION BY key ORDER BY time)` and keep `rn = 1`. |
| **Quarantine** | Bad rows go to a side table with a reason, never silently dropped. |
| **Flattening** | Turn `metadata['device']` into a real, typed, commented `device` column. |
| **ANSI mode gotcha** | `element_at(map,'missing')` throws; `map['missing']` / `getItem` returns NULL. |
| **CHECK constraint** | A rule stored in the Delta table; any write that breaks it fails. |
| **Liquid clustering** | `CLUSTER BY (cols)` + `OPTIMIZE` groups similar rows so queries skip files. |
| **CTAS** | `CREATE OR REPLACE TABLE t AS SELECT …`: atomic rebuild from a query. |
| **Feature column** | A derived fact (e.g. `subject_caps_words`) that later steps use. |
| **Grain** | Exactly what one row means. Prevents double counting after joins. |
| **Conditional aggregation** | `MAX(CASE WHEN type='opened' THEN 1 ELSE 0 END)`: pivot events into flags. |
| **Denormalising** | Copying `segment` onto the funnel table so readers don't need a join. |
| **Data leakage** | The answer key never goes into Silver; the AI must not see the labels. |
| **Broadcast join** | Ship a small table to every worker so the big table doesn't move. |

### Do it
1. Download `src/03_silver_layer.py` and import it into the same `src` folder (Import → File).
2. Connect to **Serverless** and run it **cell by cell** (Shift + Enter). Read every markdown cell.
3. At "Your first funnel from Silver", add a chart: **+ → Visualization → Funnel** (or Bar).
4. Open **Catalog → marketing → silver_contact_campaign → Lineage**. You should see
   `bronze_events → silver_events → silver_contact_campaign` and `silver_contacts` feeding in.
5. Open **silver_events → Overview**: every column has a comment. Open the **Details** tab to see the constraints.
6. Fill in the **📝 Your notes** cell.

### What you should see
- `silver_events` ≈ 216,000 rows = exactly the `bronze_events` count; quarantine **0**.
- The "has_…" table: `device` only on opened/clicked, `bounce_type` only on bounced, `ab_variant` on every row.
- Constraint cell: `✅ Delta rejected the bad row: …CHECK constraint valid_event_type…`.
- Clustering cell: `✅ clustered and optimized` (or a harmless "skipping" message).
- Shouty subjects at the top: CMP-0042, CMP-0007, CMP-0058, CMP-0081 (caps words and `!`).
- `silver_contact_campaign` ≈ 94,000 rows (= sent events).
- Funnel ≈ sent 94k → delivered 88k (≈94%) → opened 24k → clicked 3.4k.
- Last cell: a table of row counts and `✅ Step 3 complete`.

### Common errors
| Message | Fix |
|---|---|
| `TABLE_OR_VIEW_NOT_FOUND: bronze_events` | Run the second cell (USE CATALOG / USE SCHEMA) again; compute may have restarted. |
| `CONSTRAINT_ALREADY_EXISTS` | Re-run the constraint cell; it drops and re-adds. If it persists, run `ALTER TABLE silver_events DROP CONSTRAINT valid_event_type`. |
| `MAP_KEY_DOES_NOT_EXIST` | You used `element_at` on the map. Use `metadata['key']` or `.getItem('key')`. |
| `DELTA_VIOLATE_CONSTRAINT` while writing silver_events | Something upstream produced bad data; check `silver_events_quarantine` and bronze. |
| `AssertionError: pivot does not match event counts` | Send me the printed message and the `has_…` table. |

### Questions a tutor may ask (and good answers)
1. **Why not just delete bad rows?** Silent deletes hide problems and make numbers impossible to audit.
   Quarantine keeps them visible, countable and fixable.
2. **Why both pipeline validation and CHECK constraints?** The pipeline validates *our* writes; constraints
   protect the table against *anyone's* writes (manual inserts, other jobs). Defence in depth.
3. **What is the grain of `silver_contact_campaign` and why does it matter?** One row per contact per campaign
   sent. Summing a flag then gives distinct contacts, so open rate is "unique opens" without `COUNT(DISTINCT)`.
4. **Why keep the original `metadata` MAP in Silver?** Auditing and future needs: a key we didn't flatten today
   is still available tomorrow without reloading Bronze.
5. **Why a fixed date for `tenure_days` instead of `current_date()`?** Reproducibility: the same input must
   always give the same output, or reconciliation tests drift daily.
6. **Liquid clustering vs partitioning?** Partitioning fixes a physical folder layout and suffers with
   high-cardinality keys or small files; liquid clustering is flexible, can change keys later, and is the
   current Databricks recommendation.
7. **Why isn't the answer key in Silver?** It's evaluation data. If it flowed into tables the AI or app use,
   accuracy numbers in Step 5 would be meaningless (data leakage).

### ✋ Report back to me
Paste: (1) the final row-count table and funnel line from section 8, (2) the constraint cell output,
(3) the clustering cell output, (4) any errors. Then we do **Step 4: Gold tables + `reconcile.sql`**.


---

## Step 4 · Gold tables + `reconcile.sql`

### Why
Gold is what the business consumes: small, documented tables where every number is already calculated.
The app, Genie and the reconcile test all read the **same** Gold tables, so they can never disagree.
`tests/reconcile.sql` is a deliverable in the PDF: it proves every KPI in the app equals an independent
re-computation from the events (golden rule 4: *numbers must match*).

### Tables you'll create
| Gold table | Grain | App page |
|---|---|---|
| `gold_campaign_performance` | one campaign | 2 · leaderboard (best/worst) |
| `gold_kpi_summary` | one segment + `All Segments` | 1 · KPI tiles, funnel, segment filter |
| `gold_daily_engagement` | one day × segment + `All Segments` | 1 · 7-day rolling trend |
| `gold_ab_test_results` | one segment × variant | Genie (page 4), Step 12 |

### Concepts
| Concept | One-line meaning |
|---|---|
| **Ratio of sums** | Sum the counts, then divide. Never average campaign rates. |
| **`try_divide`** | Division that returns NULL on ÷0 instead of failing (ANSI mode). |
| **Deterministic ranking** | `ROW_NUMBER()` + a tie-breaker column, so the same data gives the same order every run. |
| **Minimum-volume rule** | Only campaigns with ≥ 500 delivered can be best/worst. Tiny samples lie. |
| **GROUPING SETS** | Several GROUP BYs in one query, e.g. per segment *and* the grand total. |
| **Date spine** | Generate every calendar day so quiet days are 0, not missing. |
| **Rolling window** | `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` = today + 6 days before. |
| **`WINDOW w AS (...)`** | Name a window once, reuse it in many columns. |
| **Baseline comparison** | Put variant A's rate on every row of its segment with a window, then subtract. |
| **Data product** | Table + comments + properties + owner + a test that proves it's right. |
| **Reconciliation test** | Compute each KPI two independent ways; any difference = a bug. |
| **Widget / parameter** | `CREATE WIDGET` + `:catalog` lets one file run in any catalog (and in a Job later). |
| **`raise_error`** | Make a SQL query fail on purpose, so a scheduled Job stops on bad data. |

### Do it
1. Download `src/04_gold_tables.py` and import it into your `src` folder.
2. Run it **cell by cell**. Make the line chart at "Chart it": X = `day`, Y = `rolling_open_pct` and
   `daily_open_pct` (add both as Y columns), no group by.
3. Create a folder `tests` **next to** `src` (in the same parent folder): ⋮ → Create → Folder. Import
   `tests/reconcile.sql` into it. It opens as a **SQL notebook**.
4. In the reconcile notebook, **Connect → Serverless**. Run the first cell, then set the **catalog** box at the
   top to your catalog (`marketing_accel`, or `workspace`). Then **Run all**.
5. Open **Catalog → marketing → gold_kpi_summary**: check the comments (Overview) and properties (Details).
6. Fill in the 📝 notes cell in notebook 04.

### What you should see
- Leaderboard: **Bottom 5** = CMP-0007, 0023, 0042, 0058, 0081 (the shouty ones, CTR well under 1%).
  **Top 5** ≈ CMP-0012, 0035, 0064, 0077, 0095 (CTR around 10% or more).
- `gold_kpi_summary`: 7 rows (6 segments + `All Segments`). All segments: open rate ≈ 27%, CTR ≈ 3.9%, CTOR ≈ 14%.
- The rolling line is smooth; the daily line is spiky.
- A/B: B's open rate a couple of points above A in every segment.
- Notebook 04 prints `As designed (the shouty campaigns)? True` and `✅ Step 4 notebook complete`.
- `reconcile.sql`: a 25-row table, all **PASS**, then `✅ ALL 25 CHECKS PASS`.

### Common errors
| Message | Fix |
|---|---|
| `UNRESOLVED_PARAMETER` / `:catalog` not found (reconcile) | Run the `CREATE WIDGET` cell first, then fill in the box. If it still fails, replace `IDENTIFIER(:catalog)` with your catalog name, e.g. `USE CATALOG workspace;`. |
| `SCHEMA_NOT_FOUND marketing` | Wrong catalog in the box. Use the one `00_config` printed. |
| `TABLE_OR_VIEW_NOT_FOUND gold_…` in reconcile | Run notebook 04 first. |
| Reconcile row says **FAIL** | That's the test doing its job. Paste me the failing rows. |
| `DIVIDE_BY_ZERO` | You used `/` instead of `try_divide` somewhere in your own edits. |
| `.sql` file imported as a plain file, not a notebook | Make sure the first line is `-- Databricks notebook source`, then import again. |

### Questions a tutor may ask (and good answers)
1. **Why not calculate KPIs in the app?** Then the app, Genie and dashboards would each have their own formula
   and drift apart. One Gold table = one definition = one number everywhere.
2. **Why is averaging campaign open rates wrong?** Big and small campaigns would count equally. The real rate is
   total opens ÷ total delivered (ratio of sums).
3. **Why a minimum of 500 delivered for the leaderboard?** Small samples produce extreme rates by chance;
   ranking them would mislead the CMO.
4. **Why `ROW_NUMBER` and not `RANK`?** `RANK` gives ties the same number (two "#1"s); with a tie-breaker,
   `ROW_NUMBER` always gives exactly one best and one worst, which the app and tests rely on.
5. **What does the date spine fix?** Without it, a "7-row" window over days with no activity would cover more
   than 7 calendar days, so the "7-day" rate would be wrong.
6. **How does reconcile.sql prove anything if it reads the same data?** It takes a *different path*: raw
   `silver_events` with fresh formulas, versus the Gold pipeline via `silver_contact_campaign` and
   aggregation. A bug in a join, filter, rounding or ranking shows up as a mismatch.
7. **What happens in production when a check fails?** `raise_error` fails the Job task, the app's refresh does
   not run, alerts go out, and nobody sees a wrong number. (We wire this up in Step 10.)

### ✋ Report back to me
Paste: (1) the final output of notebook 04 (Bottom 5 + the "All segments" line), (2) the reconcile result line
and any FAIL rows, (3) any errors. Then we do **Step 5: AI feedback enrichment** (`ai_analyze_sentiment`,
`ai_classify`, and measuring AI accuracy against the answer key).


---

## Step 5 · AI feedback enrichment (sentiment + themes)

### Why
The PDF's core AI for Marketing is *"sentiment and themes"*. The CMO wants to know **why** the worst campaigns
fail, and the answer is in 118 free-text comments nobody has time to read. The AI reads them all. But an AI
label is only useful if you can **prove** it's right, so we measure accuracy against the answer key and
check fairness across segments ("GenAI with guardrails" and "fairness / responsible AI" are assessed
capabilities in the PDF).

### Tables you'll create
| Table | Grain | Purpose |
|---|---|---|
| `silver_feedback_ai` | one feedback | raw AI answers, stored once (cache) |
| `gold_feedback_insights` | one feedback | sentiment + theme from the best method → App page 2 |
| `gold_campaign_feedback_summary` | one campaign with feedback | counts, top negative theme, AI one-line summary → App page 2 |
| `gold_ai_eval_metrics` | one evaluation run × task × method | accuracy history (appended every run) |

### Concepts
| Concept | One-line meaning |
|---|---|
| **AI Functions** | Call an LLM from SQL: `ai_query`, `ai_analyze_sentiment`, `ai_classify`, `ai_mask`. |
| **Foundation model endpoint** | A model hosted by Databricks (your Llama 3.3 70B from Unity Gateway). |
| **Task function vs prompt** | Ready-made function vs your own instructions to a chosen model. |
| **Prompt engineering** | Role, allowed answers with descriptions, strict format, temperature 0. |
| **Temperature** | Randomness of the model. 0 = most likely answer every time (best for labelling). |
| **Batch inference** | Run the model over a whole table in one SQL statement. |
| **Caching AI output** | Store answers in a table; never pay twice; results stay stable. |
| **Output guardrail** | Map free text to an allowed label, or `unclassified`. Never trust raw LLM text. |
| **Evaluation set** | Labelled examples (our answer key) used only to measure accuracy. |
| **Accuracy / confusion matrix** | How often it's right / which labels get mixed up. |
| **Evidence-based choice** | Pick the method with the best measured accuracy, not the fanciest one. |
| **LLMOps** | Track accuracy every run (`gold_ai_eval_metrics`) to catch regressions. |
| **Fairness check** | Compare accuracy across groups; flag big gaps. |
| **Grounded generation** | Give the model the source texts and forbid inventing facts. |
| **PII redaction** | `ai_mask` hides names, emails, phones before text goes anywhere. |
| **Data leakage** | Labels are used for evaluation only, never stored in app tables. |

### Do it
1. Download `src/05_ai_feedback.py`, import into `src`, connect to **Serverless**.
2. Run **cell by cell**. Section 3 (all 118 rows × 2–4 AI calls) can take a few minutes; let it finish.
3. At the confusion matrix, make a **Heatmap** (X = `predicted`, Y = `true_theme`, colour = `n`).
4. Re-import **`tests/reconcile.sql`** (it now has 28 checks, including 3 for feedback): delete the old
   `reconcile` notebook in `tests`, import the new file, set `catalog` = `marketing_accel`, **Run all**.
5. Open **Catalog → marketing → gold_ai_eval_metrics** to see the accuracy history table.
6. Fill in the 📝 notes cell.

### What you should see
- Section 1: `Model replied: OK`.
- Section 2: `Task functions available: True` (if False, that's fine: the prompt method is used).
- Section 5: four accuracy lines (two if task functions aren't available). Expect sentiment **≥ 85%** and
  theme **≥ 75%**, with one of each marked `← chosen`. The prompt with label descriptions usually wins on themes.
- Fairness: probably `✅ No segment is more than 15 points below overall accuracy`.
- Negative themes at the top: misleading subject line, too frequent, irrelevant content, broken link.
- Section 8: AI summaries for the Bottom 5 campaigns (each ~80–100% negative).
- `ai_mask`: the name, email and phone replaced by `[MASKED]` (or "not available here").
- Last cell: `✅ Step 5 complete`. Reconcile: `✅ ALL 28 CHECKS PASS`.

### Common errors
| Message | Fix |
|---|---|
| `Cannot reach databricks-meta-llama-…` | Check the exact endpoint name in Unity Gateway; update `LLM_ENDPOINT` in `00_config`. Backup: `databricks-gpt-oss-120b`. |
| `RESOURCE_EXHAUSTED` / `429` / rate limit | Free Edition has usage limits. Wait 1–2 minutes and re-run the cell. |
| `AI_FUNCTION_…` / `not supported` on task functions | Fine: the notebook detects it and uses the prompt method only. |
| Many `unclassified` | Look at `llm_theme_raw` in `silver_feedback_ai`: the model is adding extra words. Tell me what it says. |
| Reconcile `TABLE_OR_VIEW_NOT_FOUND gold_feedback_insights` | Run notebook 05 before reconcile. |

### Questions a tutor may ask (and good answers)
1. **Why store AI results in a table instead of calling the model in the app?** Cost, speed and stability. An
   LLM call takes seconds and costs money; the same comment would be re-labelled on every page load, possibly
   differently. Batch once, read many times.
2. **How do you know the AI is right?** We measured it: accuracy against a labelled evaluation set, plus a
   confusion matrix showing exactly which themes it confuses.
3. **Why compare two methods?** To choose by evidence. Task functions are simpler; the prompt can explain what
   each label means. The data decides.
4. **What is a guardrail here?** The model may answer in any form. We only accept our 8 labels; anything else
   becomes `unclassified`, so a weird answer is visible and counted, never silently wrong.
5. **What does the fairness check protect against?** If the AI misreads one group's feedback, that group's
   problems disappear from the CMO's view. We compare accuracy per segment and flag large gaps.
6. **Why temperature 0?** Labelling should be repeatable: the same input should give the same label.
7. **What happens when there are no labels (real life)?** You label a sample by hand (a few hundred), evaluate
   on it, choose the method, then apply it to everything. Re-evaluate whenever the model or prompt changes,
   and track it in a table like `gold_ai_eval_metrics`.

### ✋ Report back to me
Paste: (1) the 4 accuracy lines from section 5, (2) the fairness result, (3) one AI summary (e.g. CMP-0042),
(4) the reconcile result, (5) any errors. Then we do **Step 6: Copy Studio** (AI-generated email variants with
guardrails and a compliance check).


---

## Step 6 · Copy Studio: AI email variants + guardrails + compliance

### Why
App page 3 in the PDF: *"3 email variants for a segment via `ai_query`, each with a compliance label from
`ai_classify`"*, and demo beats 4–5: *"3 variants generated → compliance passed"*. A marketing AI that can
invent a 40% discount or shout "LAST CHANCE!!!" is a legal and brand risk, so the real skill here is not
generating text but **controlling** it.

### Tables you'll create
| Table | Grain | Purpose |
|---|---|---|
| `gold_copy_studio_variants` | one segment × variant (18 rows) | **demo cache** the app reads in Demo Mode |
| `copy_studio_audit_log` | one variant per run (appended) | audit trail: what the AI wrote, with which prompt and model |

### Concepts
| Concept | One-line meaning |
|---|---|
| **Data-grounded prompt** | The prompt is built from Gold: best/worst subject lines, rates, complaints. |
| **Brief = allowed facts** | The AI may only use numbers and offers from the brief. |
| **Structured output** | Ask for JSON, cut it out of the reply, validate its shape. |
| **Temperature 0.7 vs 0** | Variety for creative writing; repeatability for labelling. |
| **Rule guardrails** | Python checks: length, `!`, CAPS, spam phrases, unsubscribe line, placeholders. |
| **Hallucination check** | Any number not in the brief = possible invented offer → flagged. |
| **Self-correction loop** | Send the list of problems back to the model and regenerate (max 3 tries). |
| **LLM compliance classifier** | `ai_classify` judges meaning: misleading, pressure, stereotyping, or compliant. |
| **Human in the loop** | `PASS` only if rules *and* label are clean; otherwise `REVIEW` by a person. |
| **Guardrail testing** | Run the checker on known-bad copy and know its blind spots. |
| **Demo cache** | Pre-generated results so the live demo never waits on, or fails because of, the LLM. |
| **Audit log** | Every AI output stored with prompt version and model, appended forever. |
| **Prompt versioning** | `PROMPT_VERSION` changes whenever the prompt changes. |

### Do it
1. Download `src/06_copy_studio_ai.py`, import into `src`, connect to **Serverless**.
2. Run **cell by cell**. In section 2, **read the printed prompt** carefully: that's what the model sees.
3. Section 3 prints 3 variants for Lapsed Customers. Read them like a CMO would.
4. Section 5 generates for all 6 segments (1–3 minutes).
5. Check sections 6–9 and fill in the 📝 notes.

### What you should see
- Section 1: `temperature control: True` and `ai_classify available: True/False` (False is fine).
- Section 4: most variants `✅ all rules pass`; some may show a problem (that's what the loop fixes).
- Section 5: one line per segment with `attempts: 1`–`3` and `rule problems left: 0` (ideally).
- Section 6 table: 18 rows; most `compliance_status = PASS`.
- Section 7: `Guardrail caught 4 of 5` with CMP-0023 passing (read the note on why: frequency, not wording).
- Section 9: the worst campaign's shouty subject next to 3 calm AI subjects.
- Last cell: `Variants: 18 · PASS: …` and `✅ Step 6 complete` (≥ 12 PASS expected).

### Common errors
| Message | Fix |
|---|---|
| `JSONDecodeError` / `expected 3 variants` in section 3 | The model answered in the wrong format once. Re-run the cell; section 5 retries automatically. |
| `RuntimeError: … no usable output after 3 attempts` | Re-run section 5. If it repeats, try `databricks-gpt-oss-120b` as `LLM_ENDPOINT`. |
| `RESOURCE_EXHAUSTED` / `429` | Free Edition rate limit. Wait 1–2 minutes, re-run the cell. |
| Many `REVIEW` with "numbers not in the brief" | The model invents details. Paste me 2 examples; we tighten the prompt and bump `PROMPT_VERSION`. |
| `AssertionError: the guardrail only caught …` | Paste me the section 7 output. |

### Questions a tutor may ask (and good answers)
1. **Why both rules and an AI compliance check?** Rules are cheap, exact and explainable but only catch
   patterns. The AI catches meaning (a misleading claim with no "!" in it). Together: defence in depth.
2. **How do you stop the AI inventing offers?** The brief is the only source of facts, the prompt forbids
   invention, and a rule flags any number not in the brief. Flagged copy can't reach `PASS`.
3. **Why not auto-send `PASS` emails?** Accountability. AI drafts, humans approve. `PASS` means "ready for
   review", which speeds people up without removing them.
4. **What is the self-correction loop?** If the draft breaks rules, the exact problems are sent back to the
   model and it tries again (max 3). The best attempt is kept and the number of attempts is recorded.
5. **Why a demo cache?** Live LLMs can be slow or rate-limited. Demo Mode shows the stored results instantly;
   Live Mode calls the model. The PDF requires *Demo Mode first*.
6. **What can't your guardrail catch?** Problems outside the text, such as sending too often (CMP-0023).
   That needs a frequency-capping rule on the send schedule.
7. **How would you prove copy quality improves?** A/B test AI variants against human ones and track CTR in
   `gold_ab_test_results`, plus a human rating sample (LLM-as-judge in Step 12).

### ✋ Report back to me
Paste: (1) the section 5 attempts lines, (2) the last-cell summary line, (3) the section 7 result,
(4) one AI subject line you like, (5) any errors. Then we do **Step 7: the Genie space** ("Ask Your Data").


---

## Step 7 · Genie space ("Ask Your Data")

### Why
PDF deliverable: *"a Genie space with 5–8 curated questions"*, embedded in App page 4. Genie turns English
into SQL over your Gold tables, so the CMO can ask follow-up questions nobody built a chart for. A text-to-SQL
assistant is only trustworthy if it has good metadata, clear instructions and tested example questions.
That's what this step builds.

### Files
| File | What it is |
|---|---|
| `src/07_genie_prep.py` | audits comments, adds PK/FK keys, stores the 8 curated questions, shows expected answers |
| `genie/instructions.md` | paste-ready **General instructions** for the space (definitions, which table to use, style) |
| `genie/curated_questions.md` | the 8 questions + trusted SQL (sample questions, example SQL, benchmarks) |

### Concepts
| Concept | One-line meaning |
|---|---|
| **Genie space** | A chat room over chosen tables, with instructions, run on a SQL warehouse. |
| **Text-to-SQL** | The LLM writes SQL from a question; you see and can check the SQL. |
| **Metadata = accuracy** | Table/column comments and keys are what Genie reads to understand data. |
| **`information_schema`** | Built-in views describing tables, columns, comments, constraints. |
| **Informational PK/FK** | Keys that aren't enforced but tell tools how tables join. |
| **General instructions** | Business rules in plain English (definitions, "All Segments" = total). |
| **Example SQL (trusted queries)** | Your own correct SQL for typical questions; Genie imitates it. |
| **Benchmarks** | Questions with known correct answers to score Genie, like Step 5's answer key. |
| **Least privilege** | Only Gold tables; no PII tables like `silver_contacts`. |

### Do it: part A (notebook)
1. Import `src/07_genie_prep.py` into `src` and run it **cell by cell**.
2. Section 1 shows undocumented columns (the `_processed_at` ones), fixes them, then asserts none are left.
3. Section 4 prints the expected answer of every curated question. Keep this tab open: you'll compare.

### Do it: part B (create the space in the UI)
Databricks renames buttons now and then; if something looks different, send me a screenshot.
1. Left sidebar → **Genie** (in your workspace it's called **Genie Agents**) → **New** / **Create**.
2. **Select data**: browse to `marketing_accel` → `marketing` and tick the 6 tables the notebook printed:
   `gold_kpi_summary`, `gold_campaign_performance`, `gold_daily_engagement`, `gold_ab_test_results`,
   `gold_feedback_insights`, `gold_campaign_feedback_summary`. Click **Create**.
3. **Settings** (gear icon or **Configure → Settings**):
   - Title: `Campaign Intelligence · Ask Your Data`
   - Description: from `genie/instructions.md`
   - SQL warehouse: **Serverless Starter Warehouse**
4. **Instructions → General instructions (Text)**: paste the whole code block from `genie/instructions.md`. Save.
5. **Instructions → SQL Queries** (may be called *Example SQL queries*): click **Add**, use the question as
   the title and paste its SQL from `genie/curated_questions.md`. Do at least questions **1, 2, 3, 4, 8**.
6. **Sample questions** (in Settings, or on the empty chat screen): add all 8 questions.
7. **Test in chat:** click each sample question. For each answer, click **Show code / See SQL** and compare the
   numbers with section 4 of the notebook.
8. **Benchmarks tab** (if you see it): add the 8 questions with their SQL as ground truth → **Run benchmarks**.
9. Copy the **space ID** from the browser URL (the long code after `/rooms/` or `/spaces/`) and write it in
   the notebook notes. The app needs it in Step 9.

### What you should see
- Notebook: `✅ Every column … has a comment`, `✅ Keys added`, 8 result tables, `✅ Step 7 prep complete`.
- Genie: answers in 1–2 sentences + a table; percentages like `27.4` (not `0.274`), because the instructions
  say so. Q1 must match the `All Segments` numbers from Step 4.
- Q3 ("Why is our weakest campaign failing?") returns CMP-0042 or another Bottom 5 campaign, with its AI
  complaint summary. This is demo beats 2–3 in one answer.
- Benchmarks: ideally 8/8; 6/8 or better is a good first result.

### Common errors
| Problem | Fix |
|---|---|
| Can't find the tables in "Select data" | Pick catalog `marketing_accel` → schema `marketing`. Refresh if you just ran Step 5/6. |
| Genie averages rates (wrong number) | Check the General instructions were saved; add that question as Example SQL. |
| Genie uses `daily_open_rate` for trends | Add question 6 as Example SQL. |
| Genie answers "0.274" | The instruction about percentages is missing; re-paste it. |
| `ℹ️ … PRIMARY KEY …` notes in section 2 | Keys are optional; Genie still works. Tell me the message. |
| Keys disappeared after re-running Step 4 | Expected: `CREATE OR REPLACE` drops them. Re-run notebook 07. |

### Questions a tutor may ask (and good answers)
1. **How do you make Genie accurate?** Good metadata (comments, keys), clear instructions with KPI
   definitions, trusted example SQL, and benchmarks to measure it. Fix wrong answers with more context, not hope.
2. **Why only Gold tables?** Smaller, documented, pre-aggregated, no PII. Fewer tables means fewer wrong joins,
   and Genie can't expose personal data it can't see (least privilege).
3. **Why put KPI definitions in the instructions if Gold already has rates?** So follow-up questions
   ("CTR for Students and SMB combined") are computed as a ratio of sums, not an average.
4. **How do you know Genie's answer is right?** Every answer shows its SQL; benchmarks compare it with trusted
   SQL; and the numbers come from the same Gold tables `reconcile.sql` verifies.
5. **Why store the curated questions in a table?** One source of truth: the Genie sample questions, the app's
   suggested-question buttons and the benchmarks all use the same list.

### ✋ Report back to me
Send: (1) the notebook's last output, (2) your **Genie space ID**, (3) how many of the 8 questions Genie
answered correctly (or the benchmark score), (4) screenshots of anything that looked different. Then we do
**Step 8: the Streamlit app, pages 1–2**.


---

## Step 8 · Streamlit app on Databricks Apps: pages 1–2

### Why
The CMO doesn't open notebooks. The PDF's main deliverable is a **Databricks App** with 4 pages. This step
builds the app's skeleton and the two analytics pages; Step 9 adds Copy Studio, Genie and Demo Mode.

| Page | Shows | Demo beat |
|---|---|---|
| 1 · Overview | segment filter, 4 KPI tiles, funnel sent→delivered→opened→clicked, 7-day rolling trend | 1 |
| 2 · Insight | Top 5 / Bottom 5 leaderboard, weakest-campaign spotlight with AI complaint summary, sentiment donut, complaint themes, comment drill-down | 2–3 |

### Files
```
app/
├── app.py              entry point: page setup, sidebar (client name + segment filter), navigation
├── app.yaml            how Databricks starts the app + settings (catalog, client name, Genie ID …)
├── requirements.txt    Python packages the app needs
├── .streamlit/config.toml   theme (optional)
├── lib/
│   ├── db.py           one cached SQL-warehouse connection + parameterised query()
│   └── ui.py           formatting, KPI tiles, white-label header, data-demo-id tagging
└── views/
    ├── 1_overview.py
    └── 2_insight.py
```

### Concepts
| Concept | One-line meaning |
|---|---|
| **Databricks Apps** | Hosts a Python web app inside the workspace, with Databricks login built in. |
| **Service principal** | The app's own identity. It needs `SELECT` grants, like a user. |
| **App resource** | A workspace object the app may use (our SQL warehouse); its ID arrives as an env var. |
| **Streamlit rerun model** | Every click re-runs the page script top to bottom; state lives in `st.session_state`. |
| **`cache_resource` vs `cache_data`** | One shared connection object vs cached query results (10 min). |
| **Parameterised query** | `WHERE segment = :segment` with a params dict: never paste user input into SQL (SQL injection). |
| **Thin app** | No KPI maths in the app: it reads Gold rates and formats them, so app = Gold = reconcile. |
| **Separation of concerns** | `lib/` (data + UI helpers) vs `views/` (pages). Easier to test and extend. |
| **White-label** | Client name and colour come from `app.yaml`, not code. |
| **`data-demo-id`** | Stable attribute on every demo element (`key="demo-…"`), for scripted demos and recordings. |
| **Ratio of sums in the UI** | Deltas compare a segment with the total row, both precomputed. |

### Do it: part A (put the files in the workspace)
1. In **Workspace → your project folder**, create a folder **`app`** (⋮ → Create → Folder).
2. Inside `app`, **Import → File** for `app.py`, `app.yaml`, `requirements.txt`.
3. Inside `app`, create folders **`lib`** and **`views`**. Import `lib/db.py`, `lib/ui.py` into `lib`
   and `views/1_overview.py`, `views/2_insight.py` into `views`. (`lib/__init__.py` and `.streamlit/` are
   optional.)
4. **Check the icons:** these must be plain **files** (document icon), not notebooks. Our files have no
   notebook header, so Databricks imports them as files. If one became a notebook, delete it and instead use
   **Create → File**, give it the same name, and paste the content.

### Do it: part B (create and deploy the app)
5. Left sidebar → **Compute** → **Apps** tab → **Create app** → **Create a custom app**.
6. Name: `campaign-intelligence`. Click **Next / Configure**.
7. **App resources → Add resource → SQL warehouse**: choose **Serverless Starter Warehouse**, permission
   **Can use**, and set the **resource key** to exactly `sql-warehouse`. Click **Create app**.
8. Wait until the app compute shows **Running** (1–3 minutes).
9. **Give the app access to the data.** On the app page, find its **service principal** (an ID or name under
   *Authorization* / *App details*). Copy it, open **SQL Editor** and run (replace the ID):
   ```sql
   GRANT USE CATALOG ON CATALOG marketing_accel TO `<service-principal-id>`;
   GRANT USE SCHEMA ON SCHEMA marketing_accel.marketing TO `<service-principal-id>`;
   GRANT SELECT ON SCHEMA marketing_accel.marketing TO `<service-principal-id>`;
   ```
10. On the app page, click **Deploy** → choose the source folder: your project folder → **`app`** → **Deploy**.
11. When the deployment shows **Succeeded**, click the **app URL**.

### What you should see
- Sidebar: **📬 Northwind Outfitters (demo)**, a **Segment** dropdown, and pages **Overview** and **Insight**.
- Overview, All Segments: tiles **≈ 88k delivered · 26.6% open · 3.83% CTR · 14.4% click-to-open**:
  exactly your Step 4 / Genie numbers. A funnel, and a smooth blue rolling line over a grey daily line.
- Pick **Students**: tiles change and show `+/– pts vs all segments`.
- Insight: Bottom 5 = CMP-0007/0023/0042/0058/0081; spotlight on the weakest one with its AI summary;
  sentiment donut; complaint themes; comments table.
- Optional: right-click a KPI tile → **Inspect** → you'll find `data-demo-id="kpi-open-rate"`.

### Common errors (app page → **Logs** tab shows the details)
| Message | Fix |
|---|---|
| `KeyError: 'DATABRICKS_WAREHOUSE_ID'` | The resource key isn't `sql-warehouse`. Edit the app → resources → fix the key → redeploy. |
| `PERMISSION_DENIED` / `INSUFFICIENT_PERMISSIONS` | Grant the app's service principal USE CATALOG, USE SCHEMA and SELECT. Easiest: Catalog → `marketing_accel` → Permissions → Grant → pick the app by name. In SQL you must use its **Application ID** (UUID), not its display name. |
| `TABLE_OR_VIEW_NOT_FOUND` | Wrong `CATALOG` in `app.yaml` (use `workspace` if that's yours), or Steps 4–5 tables missing. |
| `ModuleNotFoundError: lib` | Folder layout is wrong: `lib/` and `views/` must be inside `app/`, next to `app.py`. |
| `SyntaxError` on line 1 of a `.py` | That file was imported as a notebook. Recreate it with **Create → File**. |
| "App not available" | Still starting or deploying. Wait a minute and refresh. |

### Questions a tutor may ask (and good answers)
1. **How does the app log in to the data?** As its own service principal (created with the app). We granted
   it read-only access to one schema: least privilege.
2. **Why are there no KPI formulas in the app?** All maths lives in Gold and is proven by `reconcile.sql`. The
   app only formats, so the app can't disagree with the tests.
3. **How do you prevent SQL injection?** User choices go in as named parameters (`:segment`), never pasted
   into the SQL text. Table names, which can't be parameters, are validated against a strict pattern.
4. **Why caching?** Every click re-runs the script. Without `st.cache_data`, every click would query the
   warehouse again: slow and costly. Results refresh every 10 minutes.
5. **How would you re-brand this for another client?** Change `CLIENT_NAME` / `BRAND_COLOR` / `CATALOG` in
   `app.yaml` and redeploy. No code changes.
6. **What is `data-demo-id` for?** Stable hooks for demo automation and recordings (Step 11). CSS classes
   and layouts change between versions; these IDs don't.

### ✋ Report back to me
Send: (1) screenshots of both pages (All Segments), (2) the KPI tile values, (3) any error from the Logs
tab. Then we do **Step 9: Copy Studio + Ask Your Data pages, Demo Mode and white-label**.


---

## Step 9 · Copy Studio + Ask Your Data, Demo Mode and white-label

**Goal:** finish the 4-page app the PDF asks for. Page 3 writes 3 email variants with compliance labels;
page 4 puts your Genie space inside the app. A **Demo Mode** switch makes every demo safe, **Reset** gives a
clean start, and the client name can be changed live (white-label).

### Concepts
| Concept | One-line meaning |
|---|---|
| **Demo Mode first** (PDF golden rule) | A demo must never depend on a live AI call. Demo Mode shows results generated and checked earlier (Step 6 table, Step 7 trusted SQL): instant and identical every time. |
| **Live Mode** | The same pages call the LLM and Genie now. Proves it's real; used for "ask me anything" moments. |
| **Graceful degradation** | If a live call fails, the page says so and points to Demo Mode instead of crashing. |
| **App resources** | Things the app may use (warehouse, serving endpoint, Genie space). Adding one grants the app's service principal permission on it. |
| **Foundation Model API from Python** | `WorkspaceClient().serving_endpoints.query(...)`: the Python twin of SQL `ai_query`. |
| **Genie Conversation API** | `w.genie.start_conversation_and_wait(space_id, question)` returns Genie's answer text and SQL. Follow-ups use the same conversation id, so "and for Students?" keeps context. |
| **Shared guardrails** | `lib/compliance.py` uses the *same* rules and labels as notebook 06, so live copy is checked exactly like the stored copy. |
| **Self-correction** | If a draft breaks rules, the problems are sent back to the model once ("fix ALL of them"). |
| **Session state** | `st.session_state` remembers things per browser tab between clicks: the toggle, chat history, last result. Reset clears it. |
| **White-label** | Client name comes from `app.yaml` (`CLIENT_NAME`), and the presenter can override it in the sidebar. It's used in headers *and* in the Copy Studio prompt. |

### New and changed files (all in `app/`)
| File | What it does |
|---|---|
| `app.py` (changed) | Sidebar: segment, 🎬 Demo Mode toggle, ↺ Reset demo, White-label name. Navigation now has 4 pages. |
| `app.yaml` (changed) | New env `DEMO_MODE_DEFAULT: "true"`. |
| `requirements.txt` (changed) | `databricks-sdk>=0.50` (has the Genie API). |
| `lib/ui.py` (changed) | `client_name()`, `demo_mode()`, `md()`; header shows 🎬 Demo Mode or 🔴 Live AI. |
| `lib/llm.py` (new) | Calls the LLM serving endpoint. |
| `lib/prompts.py` (new) | Builds the Copy Studio prompt from Gold data; parses the JSON answer. |
| `lib/compliance.py` (new) | Rule guardrails + `ai_classify` compliance label + PASS/REVIEW. |
| `lib/genie.py` (new) | Genie Conversation API. |
| `views/3_copy_studio.py` (new) | Page 3. |
| `views/4_ask_your_data.py` (new) | Page 4. |

### Do this
**A · Upload the files.** In your workspace `app/` folder:
1. Replace `app.py`, `app.yaml`, `requirements.txt` and `lib/ui.py` with the new versions
   (delete the old file, then ⋮ → Import → File, or open it and paste the new content).
2. Import the new files: `lib/llm.py`, `lib/prompts.py`, `lib/compliance.py`, `lib/genie.py`,
   `views/3_copy_studio.py`, `views/4_ask_your_data.py`. Check each has a **file** icon, not a notebook icon.

**B · Give the app two more resources.** App page → **Settings** → **Resources** → **+ Add resource**:
1. **Model** (the UI's name for a serving endpoint) → `databricks-meta-llama-3-3-70b-instruct` → permission **Can query** → key `serving-endpoint`.
2. **Genie Agent** (the UI's name for a Genie space) → *Campaign Intelligence · Ask Your Data* → permission **Can run** → key `genie-space`.
3. Save. (If a type isn't offered on Free Edition, skip it: Demo Mode still works; only that Live feature won't.)

**C · Deploy and test.** Click **Deploy** (same `app` folder). When it's Running, open the URL and check:
1. Sidebar: 🎬 Demo Mode is **on**, there's a **↺ Reset demo** button and a **White-label** expander.
2. **Copy Studio** (Demo Mode on): pick **Lapsed Customers** → ✨ Generate. 3 cards appear instantly, each
   with ✅ PASS or ⚠️ REVIEW and the compliance label. The count matches notebook 06's
   `gold_copy_studio_variants` for that segment.
3. **Ask Your Data** (Demo Mode on): click "What are our overall open rate…". Answer table: **26.6 / 3.83 / 14.4**.
4. Switch Demo Mode **off**. Copy Studio → Generate: a progress box shows drafting → rule check → labelling
   (20–60 s). Ask Your Data → type *"Which segment has the best click-to-open rate?"* → Genie answers
   (10–30 s) with its SQL under "Show the SQL". Expected: Loyal Customers.
5. White-label: type `Acme Outdoor` → every header changes. Click **↺ Reset demo** → back to Overview,
   All Segments, Demo Mode on, original name, chat cleared.

### Common errors
| Message | Fix |
|---|---|
| Live Copy Studio: "Live generation failed: … PERMISSION_DENIED" | Add the serving endpoint resource (B1) and redeploy. |
| Ask Your Data live: "Genie is unavailable … does not have permission" | Add the Genie space resource with **Can run** (B2). Or Genie space → Share → add `app-1werb6 campaign-intelligence` → Can run. |
| `AttributeError: 'WorkspaceClient' object has no attribute 'genie'` | Old SDK: check `requirements.txt` says `databricks-sdk>=0.50`, redeploy. |
| `TABLE_OR_VIEW_NOT_FOUND: gold_copy_studio_variants` / `genie_curated_questions` | Run notebooks 06 / 07 first. |
| Compliance shows "LLM classifier" instead of "ai_classify" | Fine: `ai_classify` wasn't available on the warehouse, so the fallback was used (same as notebook 06). |

### Questions a tutor may ask (and good answers)
1. **Why have a Demo Mode at all?** LLMs are slow, cost money and can fail or say something different each
   time. A client demo must be fast and repeatable, so it uses answers generated and checked in advance.
   Live Mode proves it's real.
2. **How do you stop the AI writing something non-compliant?** Three layers: a prompt with explicit rules and
   real data; deterministic rule checks (length, caps, spam phrases, invented numbers, unsubscribe line) with
   one self-correction retry; an independent `ai_classify` compliance label. Only rules-clean **and**
   "compliant" copy gets PASS; everything else needs a human.
3. **Can a user make Genie delete data?** No. Genie only writes `SELECT`s, and the app runs them as a service
   principal that has SELECT only. Permissions, not prompts, are the real safety net.
4. **Why are the suggested questions read from a table?** One source of truth (`genie_curated_questions`):
   the same 8 questions are Genie samples, app buttons and benchmarks.
5. **How would you re-brand for a new client?** Change `CLIENT_NAME` in `app.yaml` (or type it in the
   sidebar during a demo). The name also flows into the Copy Studio prompt.

### ✋ Report back to me
Send: (1) a screenshot of Copy Studio in Demo Mode, (2) Ask Your Data with the Q1 answer, (3) one Live
attempt of each (or the error). Then we do **Step 10: Asset Bundle + Git + Jobs**.

---

## Step 10 · Asset Bundle + Git + Jobs (everything as code)

**Goal:** PDF golden rule *"everything is code"*. Until now you built things by clicking. Now the whole
project (8 notebooks, the reconcile test, the job that runs them in order, and the app) lives in **Git**
and is deployed by an **Asset Bundle**. Anyone can rebuild your project in a fresh workspace with one deploy.

### Concepts
| Concept | One-line meaning |
|---|---|
| **Git** | Version control: every change is a commit with a message; you can see who changed what and undo it. |
| **GitHub repo** | Your project's home online. Tutors review code there; CI/CD starts from there. |
| **Git folder** (Databricks) | A workspace folder connected to a Git repo: pull, commit and push from Databricks. |
| **Asset Bundle** (DAB) | YAML files (`databricks.yml` + `resources/*.yml`) that describe jobs, apps, etc. Deploying a bundle creates or updates them to match the YAML: *infrastructure as code*. |
| **Variables** | `${var.catalog}`: values that change per environment/client, kept in one place. |
| **Targets** | `dev` (your sandbox: names prefixed `[dev you]`, schedules paused) and `prod` (the real one). Same code, different settings. |
| **Lookup** | `warehouse: "Serverless Starter Warehouse"` finds the ID by name, so no IDs are hard-coded. |
| **Lakeflow Job** | Runs tasks on a schedule or on demand. Tasks form a **DAG**: each starts when the tasks it depends on succeed. |
| **Job parameters** | `catalog` is passed to every notebook as a widget; `00_config` reads it. dev and prod can use different catalogs. |
| **Quality gate** | `reconcile_gate` runs `tests/reconcile.sql`. If any KPI check fails, it raises an error and the AI tasks after it never run: wrong numbers never reach the CMO, and no money is spent on AI for bad data. |
| **Parallel tasks** | `copy_studio` and `genie_prep` both depend only on the gate, so they run at the same time. |
| **Retries** | AI tasks retry once after 60 s: endpoints sometimes time out. |
| **Idempotent** | Re-running the job gives the same tables (CREATE OR REPLACE, IF NOT EXISTS, seeded data). Safe to retry. |

### The job DAG
```
generate_source_data ─► bronze_clone ─► silver ─► gold ─► ai_feedback ─► reconcile_gate ─┬─► copy_studio
                                                                          (quality gate)  └─► genie_prep
```

### New and changed files
| File | What it is |
|---|---|
| `databricks.yml` | Bundle name, variables, `dev` / `prod` targets. |
| `resources/marketing_pipeline.job.yml` | The job: 8 tasks, parameters, paused daily schedule, failure e-mail to you, retries. |
| `resources/campaign_intelligence.app.yml` | The app + its 3 resources (warehouse, model, Genie). |
| `src/00_config.py` (changed) | Reads the `catalog` job parameter if there is one. |
| `.gitignore` | Keeps bundle state, caches and secrets out of Git. |
| `README.md` | What the repo is and how to deploy it. |

The repo-ready folder is **`Downloads/marketing-accelerator-repo`** (notebooks in `src/`, like a real project).

### Do this
**A · Put the project on GitHub**
1. On github.com (create a free account if needed): **New repository** → name `marketing-accelerator` →
   **Private** → do **not** add a README → **Create**.
2. On your Mac, open **Terminal** and run (replace `<your-github-name>`):
   ```bash
   cd ~/Downloads/marketing-accelerator-repo
   git init -b main
   git add .
   git commit -m "Marketing accelerator: pipeline, reconcile tests, app, bundle"
   git remote add origin https://github.com/<your-github-name>/marketing-accelerator.git
   git push -u origin main
   ```
   If it asks for a password, GitHub needs a **personal access token** (GitHub → Settings → Developer
   settings → Personal access tokens), which you type yourself. Refresh the repo page: your files are there.

**B · Connect Databricks to GitHub**
1. Databricks: your avatar (top right) → **Settings** → **Linked accounts** → **Add Git credential** →
   provider **GitHub** → **Link Git account** → authorise in the GitHub pop-up.
2. **Workspace** → your user folder → **Create** → **Git folder** → paste the repo URL → **Create Git folder**.

**C · Decide about the app you made by hand (once)**
The bundle wants to own an app called `campaign-intelligence`, but one already exists (made with clicks).
Simplest: on the app page → ⋮ → **Delete** the hand-made app. The bundle recreates it from code.
You'll need to re-grant the **new** app's service principal (Catalog → `marketing_accel` → Permissions → Grant →
USE CATALOG, USE SCHEMA, SELECT), because a new app gets a new identity.
(Advanced alternative: keep it and run `databricks bundle deployment bind campaign_intelligence campaign-intelligence` from the CLI.)

**D · Deploy the bundle (in the workspace, no installs)**
1. Open the Git folder. Click `databricks.yml`. A **bundle / Deployments** panel (🚀 icon) appears on the left.
2. Target: **dev** → **Deploy**. Wait for "Deployment succeeded".
3. It created: a job **`[dev <you>] marketing-accelerator-pipeline`** and the app.

**E · Run the job**
1. **Jobs & Pipelines** → open the `[dev …] marketing-accelerator-pipeline` job → **Run now**.
2. Watch the **graph**: boxes turn green left to right (≈15–30 min; 05 and 06 are the slow AI ones).
   `copy_studio` and `genie_prep` run side by side after `reconcile_gate`.
3. When all are green: open the app (start it if stopped, then **Deploy** from the app page if it shows
   "app not deployed", using the bundle's `files/app` folder). The numbers must still be **26.6% / 3.83% / 14.4%**.

**F · (Optional, impressive) prove the gate works**
Temporarily change one expected value in `tests/reconcile.sql` (e.g. the total sent count +1), commit, deploy,
run: `reconcile_gate` turns red, `copy_studio` and `genie_prep` show **Upstream failed**, and you get an e-mail.
Undo the change afterwards.

### Common errors
| Message | Fix |
|---|---|
| `An app with the same name already exists` | Do C (delete the hand-made app, or bind it). |
| `cannot resolve variable warehouse_id` / warehouse not found | Your warehouse has another name: SQL Warehouses → copy its exact name into `databricks.yml` → `lookup: warehouse:`. |
| `unknown field: genie_space` | Older bundle version: delete the `genie-space` block from the app YAML and add the Genie resource by hand (Step 9). |
| A task fails with `Notebook not found: ./00_config` | `00_config.py` must be in `src/` next to the other notebooks. |
| `reconcile_gate` fails | Good: the gate did its job. Open the task output, find the FAIL rows, fix the Gold logic. |
| `git push` → `Authentication failed` | Use a personal access token, not your GitHub password. |

### Questions a tutor may ask (and good answers)
1. **Why bundles instead of clicking?** Clicks can't be reviewed, repeated or rolled back. YAML in Git can:
   a new workspace (or client) gets an identical deployment in one command, and every change is reviewed.
2. **What does the reconcile gate protect?** It stops the pipeline if any KPI disagrees with an independent
   re-computation, before AI cost is spent and before the CMO sees numbers.
3. **Why are dev jobs prefixed and paused?** So many developers can deploy their own copies to one workspace
   without clashing or running schedules by accident.
4. **How would you move to production?** `databricks bundle deploy -t prod` (ideally from CI/CD, e.g. a GitHub
   Action on merge to `main`), with `catalog` pointing at a prod catalog and a service principal as run-as.
5. **Why `max_concurrent_runs: 1`?** Two runs writing the same tables would overwrite each other.
6. **Batch or streaming?** Batch, scheduled daily. Step 12 shows how to switch ingestion to streaming.

### ✋ Report back to me
Send: (1) a screenshot of your GitHub repo, (2) the job run graph (all green, or the red task + its error),
(3) the app after the run. Then we do **Step 11: demo script, videos, brief and runbook**.
