# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Make the Gold tables "Genie-ready"
# MAGIC
# MAGIC **Genie** lets the CMO ask questions in plain English ("Which campaigns have the worst click rate?") and
# MAGIC writes the SQL for them. Genie is only as good as what it knows about your data, so before creating the
# MAGIC space (in the UI, see `LEARNING_GUIDE.md` Step 7) we make sure it has everything it needs:
# MAGIC
# MAGIC | Genie needs | We provide it with | Section |
# MAGIC |---|---|---|
# MAGIC | What each table and column means | comments on **every** Gold column (audited) | 1 |
# MAGIC | How tables join | informational **primary and foreign keys** | 2 |
# MAGIC | What "good answers" look like | 8 **curated questions** with trusted SQL, stored in a table | 3 |
# MAGIC | A way to check its answers | the expected answer of each question (your **benchmark**) | 4 |
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC * **`information_schema`**: SQL views that describe your catalog (tables, columns, comments)
# MAGIC * **Metadata audit**: finding undocumented columns automatically
# MAGIC * **Informational PK / FK constraints** in Unity Catalog (`NOT ENFORCED`, but used by Genie and BI tools)
# MAGIC * **Trusted SQL / benchmarks**: how you make and prove a text-to-SQL assistant accurate
# MAGIC * **Least privilege**: Genie gets Gold tables only, never PII tables

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")

GENIE_TABLES = ["gold_kpi_summary", "gold_campaign_performance", "gold_daily_engagement",
                "gold_ab_test_results", "gold_feedback_insights", "gold_campaign_feedback_summary"]


def sql_literal(text):
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def run(stmt):
    """Run a statement; print a short note instead of failing (used for optional metadata steps)."""
    try:
        spark.sql(stmt)
        return True
    except Exception as e:
        print("   ℹ️", stmt.split("\n")[0][:80], "→", str(e).splitlines()[0][:150])
        return False


print("Tables for Genie:", ", ".join(GENIE_TABLES))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Metadata audit: is every Gold column documented?
# MAGIC `information_schema.columns` lists every column in the catalog with its comment. One query finds every
# MAGIC column without a comment, which no human review would reliably do. The technical `_processed_at`
# MAGIC columns are still undocumented, so we fix them and re-check.

# COMMAND ----------

def undocumented():
    tables = ", ".join(sql_literal(t) for t in GENIE_TABLES)
    return spark.sql(f"""
        SELECT table_name, column_name FROM information_schema.columns
        WHERE table_schema = '{WORK_SCHEMA}' AND table_name IN ({tables})
          AND (comment IS NULL OR TRIM(comment) = '')
        ORDER BY table_name, column_name""")

display(undocumented())

for t in GENIE_TABLES:
    spark.sql(f"ALTER TABLE {t} ALTER COLUMN _processed_at COMMENT 'When the pipeline last rebuilt this row (technical).'")

missing = undocumented().collect()
assert not missing, f"Still undocumented: {[(r.table_name, r.column_name) for r in missing]}"
print(f"✅ Every column of the {len(GENIE_TABLES)} Genie tables has a comment")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Primary and foreign keys (informational)
# MAGIC In Unity Catalog, PK/FK constraints are **informational**: Delta does not block duplicates, but the keys tell
# MAGIC Genie, BI tools and people *how tables relate* ("`gold_feedback_insights.campaign_id` points to
# MAGIC `gold_campaign_performance.campaign_id`"). Genie uses them to write correct joins.
# MAGIC
# MAGIC Key columns must be `NOT NULL` first. Order matters: drop foreign keys before the primary keys they
# MAGIC reference, add primary keys before foreign keys.
# MAGIC
# MAGIC ⚠️ `CREATE OR REPLACE TABLE` (Steps 4–5) recreates a table **without** these keys, so this notebook must run
# MAGIC after them. In Step 10 the Job runs it in that order automatically.

# COMMAND ----------

PKS = {  # table -> key columns
    "gold_campaign_performance": ["campaign_id"],
    "gold_kpi_summary": ["segment"],
    "gold_daily_engagement": ["day", "segment"],
    "gold_ab_test_results": ["segment", "ab_variant"],
    "gold_feedback_insights": ["feedback_id"],
    "gold_campaign_feedback_summary": ["campaign_id"],
}
FKS = [  # (table, column, referenced table)
    ("gold_feedback_insights", "campaign_id", "gold_campaign_performance"),
    ("gold_campaign_feedback_summary", "campaign_id", "gold_campaign_performance"),
]

for t, col, _ in FKS:
    run(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {t}_{col}_fk")
for t in PKS:
    run(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {t}_pk")

ok = True
for t, cols in PKS.items():
    for c in cols:
        ok &= run(f"ALTER TABLE {t} ALTER COLUMN {c} SET NOT NULL")
    ok &= run(f"ALTER TABLE {t} ADD CONSTRAINT {t}_pk PRIMARY KEY ({', '.join(cols)})")
for t, col, ref in FKS:
    ok &= run(f"ALTER TABLE {t} ADD CONSTRAINT {t}_{col}_fk FOREIGN KEY ({col}) REFERENCES {ref} ({col})")

print("✅ Keys added" if ok else "⚠️ Some keys could not be added (see notes above). Genie still works without them.")
display(spark.sql(f"""
  SELECT table_name, constraint_name, constraint_type
  FROM information_schema.table_constraints
  WHERE table_schema = '{WORK_SCHEMA}' AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')
  ORDER BY table_name, constraint_type DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Curated questions + trusted SQL
# MAGIC The PDF asks for a Genie space with **5–8 curated questions**. Ours follow the CMO demo story
# MAGIC (overview → weakest campaign → why → what to do). Each has **trusted SQL** written by us.
# MAGIC
# MAGIC They're stored in a table, `genie_curated_questions`, so there's one source of truth:
# MAGIC * you paste them into Genie as **sample questions** and **example SQL** (Step 7 guide),
# MAGIC * the app's "Ask Your Data" page (Step 9) shows them as **suggested question buttons**,
# MAGIC * they're your **benchmarks** to test Genie's answers.

# COMMAND ----------

CURATED = [
    ("What are our overall open rate, click rate and click-to-open rate?", "Overview",
     """SELECT ROUND(100 * open_rate, 1) AS open_rate_pct, ROUND(100 * click_rate, 2) AS click_rate_pct,
       ROUND(100 * click_to_open_rate, 1) AS click_to_open_rate_pct
FROM gold_kpi_summary WHERE segment = 'All Segments'"""),
    ("Which 5 campaigns have the lowest click rate?", "Weakest campaigns",
     """SELECT campaign_id, campaign_name, subject_line, delivered, ROUND(100 * click_rate, 2) AS click_rate_pct
FROM gold_campaign_performance WHERE eligible_for_ranking
ORDER BY worst_rank LIMIT 5"""),
    ("Why is our weakest campaign failing?", "Weakest campaigns",
     """SELECT p.campaign_id, p.campaign_name, p.subject_line, ROUND(100 * p.click_rate, 2) AS click_rate_pct,
       f.negative_count, f.top_negative_theme, f.ai_complaint_summary
FROM gold_campaign_performance p
LEFT JOIN gold_campaign_feedback_summary f ON f.campaign_id = p.campaign_id
WHERE p.worst_rank = 1"""),
    ("What do customers complain about most?", "Feedback",
     """SELECT theme, COUNT(*) AS negative_feedbacks
FROM gold_feedback_insights WHERE is_negative
GROUP BY theme ORDER BY negative_feedbacks DESC"""),
    ("Which segment has the best click-to-open rate?", "Segments",
     """SELECT segment, ROUND(100 * click_to_open_rate, 1) AS click_to_open_rate_pct,
       ROUND(100 * click_rate, 2) AS click_rate_pct, delivered
FROM gold_kpi_summary WHERE NOT is_total
ORDER BY click_to_open_rate DESC"""),
    ("Show the 7-day rolling open rate for Lapsed Customers", "Trend",
     """SELECT day, ROUND(100 * rolling_7d_open_rate, 1) AS rolling_7d_open_rate_pct
FROM gold_daily_engagement WHERE segment = 'Lapsed Customers'
ORDER BY day"""),
    ("Did variant B beat variant A in each segment?", "A/B test",
     """SELECT segment, ab_variant, delivered, ROUND(100 * open_rate, 1) AS open_rate_pct,
       ROUND(100 * open_rate_lift_vs_a, 1) AS lift_vs_a_points
FROM gold_ab_test_results ORDER BY segment, ab_variant"""),
    ("How much more do we pay per click on the Bottom 5 campaigns than on the Top 5?", "Cost",
     """SELECT performance_tier, SUM(cost) AS total_cost, SUM(clicked) AS clicks,
       ROUND(try_divide(SUM(cost), SUM(clicked)), 2) AS cost_per_click
FROM gold_campaign_performance WHERE performance_tier IN ('Top 5', 'Bottom 5')
GROUP BY performance_tier"""),
]

spark.createDataFrame(
    [(i, q, topic, sql) for i, (q, topic, sql) in enumerate(CURATED, start=1)],
    "question_no INT, question STRING, topic STRING, trusted_sql STRING"
).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{WORK}.genie_curated_questions")

spark.sql("COMMENT ON TABLE genie_curated_questions IS 'Curated CMO questions with trusted SQL: Genie sample "
          "questions, app suggested questions and Genie benchmarks. One source of truth.'")
display(spark.table("genie_curated_questions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · The expected answers (your benchmark)
# MAGIC We run every trusted query now. Later, ask Genie the same question and compare. If Genie's numbers differ,
# MAGIC either its SQL is wrong (fix with instructions or example SQL) or the question is ambiguous (reword it).
# MAGIC Genie also has a built-in **Benchmarks** tab that automates this comparison (see the guide).

# COMMAND ----------

for i, (q, topic, sql) in enumerate(CURATED, start=1):
    print(f"Q{i} [{topic}] {q}")
    display(spark.sql(sql).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · ✅ Checks

# COMMAND ----------

for t in GENIE_TABLES:
    assert spark.catalog.tableExists(f"{WORK}.{t}"), f"{t} missing: run Steps 4–5 first"
assert spark.table("genie_curated_questions").count() == len(CURATED) == 8
for q, _, sql in CURATED:
    spark.sql(sql).limit(1).collect()   # every trusted query must run without error

print(f"Catalog for Genie: {CATALOG} · schema: {WORK_SCHEMA}")
print("Add these tables to the Genie space:")
for t in GENIE_TABLES:
    print(f"   {CATALOG}.{WORK_SCHEMA}.{t}")
print("✅ Step 7 prep complete. Now create the Genie space in the UI (LEARNING_GUIDE.md → Step 7).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your notes (double-click to edit)
# MAGIC * Undocumented columns found before the fix: …
# MAGIC * Keys added: … (any ℹ️ notes?)
# MAGIC * Genie space ID (from its URL, after `/rooms/` or `/spaces/`): …
# MAGIC * Benchmark: Genie answered … of 8 curated questions correctly
# MAGIC * A question Genie got wrong at first, and how I fixed it: …
