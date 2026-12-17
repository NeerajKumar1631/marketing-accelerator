# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Deep clone + data exploration (Bronze layer)
# MAGIC
# MAGIC **Goal:** copy the read-only source tables into *your* schema (the PDF's rule: *"Read from source, write only
# MAGIC to your schema"*), then explore the data until you can answer the Day-1 questions that shape every later step.
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | `USE CATALOG` / `USE SCHEMA`: short table names in SQL cells | section 0 |
# MAGIC | **DEEP CLONE** vs **SHALLOW CLONE** | section 1 |
# MAGIC | **Bronze layer** of the medallion architecture | section 1 |
# MAGIC | Delta **history**, **time travel** and **RESTORE** (undo a mistake) | section 2 |
# MAGIC | `DESCRIBE`, `DESCRIBE DETAIL`, table properties, **lineage** | section 3 |
# MAGIC | Profiling data: distinct values, ranges, nulls, duplicates | section 4 |
# MAGIC | Querying a **MAP** column: `metadata['key']`, `map_keys`, `explode` | section 5 |
# MAGIC | Data-quality rules written as SQL | section 6 |
# MAGIC | SQL and PySpark are two languages for the same engine | section 7 |
# MAGIC
# MAGIC Run it **cell by cell** (Shift + Enter) rather than *Run all*, and read each result before moving on.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Set the default catalog and schema
# MAGIC After this, SQL cells can say `bronze_events` instead of `marketing_accel.marketing.bronze_events`, and
# MAGIC `source.events` instead of `marketing_accel.source.events`. Python variables like `CATALOG` can't be used
# MAGIC inside `%sql` cells, which is why we set the defaults from Python first.

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")
display(spark.sql("SELECT current_catalog() AS catalog, current_schema() AS schema"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Deep clone the source tables into Bronze
# MAGIC | | **DEEP CLONE** | **SHALLOW CLONE** |
# MAGIC |---|---|---|
# MAGIC | Copies the data files? | ✅ yes: a fully independent copy | ❌ no: points at the source files |
# MAGIC | Survives the source being changed or deleted? | ✅ | ❌ |
# MAGIC | Speed / storage cost | slower, uses storage | instant, nearly free |
# MAGIC | Typical use | backups, moving data between environments, **a safe working copy** | quick experiments, testing a change on prod-sized data |
# MAGIC
# MAGIC A clone also copies the schema, partitioning and table properties. Re-running a clone is **incremental**: only
# MAGIC new files are copied. We prefix the copies with `bronze_` = *raw data, exactly as received*.
# MAGIC
# MAGIC The answer key `raw_feedbacks_labels` is deliberately **not** cloned: it stays in `source`, only for evaluation.

# COMMAND ----------

SOURCE_TABLES = ["events", "campaigns", "contacts", "raw_feedbacks", "raw_issues"]

for t in SOURCE_TABLES:
    spark.sql(f"CREATE OR REPLACE TABLE {WORK}.bronze_{t} DEEP CLONE {SRC}.{t}")
    spark.sql(f"COMMENT ON TABLE {WORK}.bronze_{t} IS 'Bronze: deep clone of {SRC}.{t}, unchanged.'")
    n = spark.table(f"{WORK}.bronze_{t}").count()
    print(f"bronze_{t:15s} {n:>8,} rows")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Delta superpower: history, time travel and undo
# MAGIC Every write to a Delta table creates a new **version**. You can read an old version (*time travel*) or roll the
# MAGIC table back (*RESTORE*). Let's make a "mistake" on purpose and undo it.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY bronze_campaigns;

# COMMAND ----------

good_version = spark.sql("DESCRIBE HISTORY bronze_campaigns LIMIT 1").first()["version"]
print("Current version:", good_version)

spark.sql("DELETE FROM bronze_campaigns WHERE campaign_id = 'CMP-0001'")          # oops!
print("After the mistake:", spark.table("bronze_campaigns").count(), "campaigns")

old = spark.sql(f"SELECT COUNT(*) AS n FROM bronze_campaigns VERSION AS OF {good_version}").first()["n"]
print(f"Time travel to version {good_version}:", old, "campaigns")             # the old data is still there

spark.sql(f"RESTORE TABLE bronze_campaigns TO VERSION AS OF {good_version}")    # undo
print("After RESTORE:", spark.table("bronze_campaigns").count(), "campaigns")
assert spark.table("bronze_campaigns").count() == 100

# COMMAND ----------

# MAGIC %md
# MAGIC Run `DESCRIBE HISTORY bronze_campaigns` again: you'll see the `DELETE` and the `RESTORE` as new versions.
# MAGIC Nothing is ever silently lost, which is why auditors like Delta.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY bronze_campaigns;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Look at a table's structure and metadata

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Columns and types. Note: metadata is map<string,string>
# MAGIC DESCRIBE TABLE bronze_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Physical details: format (delta), location, number of files, size in bytes
# MAGIC DESCRIBE DETAIL bronze_events;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 👀 Try this in the UI: lineage
# MAGIC Sidebar → **Catalog** → your catalog → `marketing` → `bronze_events` → **Lineage** tab.
# MAGIC Unity Catalog recorded automatically that `bronze_events` was created from `source.events`. Later it will
# MAGIC show the whole chain source → bronze → silver → gold → your app. Put a screenshot of that in your brief.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Profile the data (the Day-1 questions)
# MAGIC Tip: on any result table, click **+ → Data Profile** to get automatic histograms and null counts.
# MAGIC
# MAGIC ### Q1. Which event types exist, and how do they map to the funnel?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type,
# MAGIC        COUNT(*)                   AS events,
# MAGIC        COUNT(DISTINCT contact_id) AS contacts,
# MAGIC        COUNT(DISTINCT campaign_id) AS campaigns
# MAGIC FROM bronze_events
# MAGIC GROUP BY event_type
# MAGIC ORDER BY events DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Funnel = **sent → delivered → opened → clicked**. `bounced` is the opposite of delivered.
# MAGIC `unsubscribed` and `spam_report` are *negative signals* we'll track as KPIs too.
# MAGIC
# MAGIC ### Q2. Can a contact open the same campaign more than once? (decides "unique" vs "total" opens)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type, MAX(n) AS max_events_per_contact_and_campaign
# MAGIC FROM (SELECT event_type, campaign_id, contact_id, COUNT(*) AS n
# MAGIC       FROM bronze_events GROUP BY ALL)
# MAGIC GROUP BY event_type;

# COMMAND ----------

# MAGIC %md
# MAGIC In our data the answer is **1 for every type**, so unique opens = total opens. Real platforms record repeat
# MAGIC opens, so our KPI definitions will still count **distinct contacts**: the logic then stays correct on real data.
# MAGIC
# MAGIC ### Q3. What period does the data cover, and how busy is each day?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT MIN(event_date) AS first_event, MAX(event_date) AS last_event,
# MAGIC        DATEDIFF(MAX(event_date), MIN(event_date)) AS days_covered
# MAGIC FROM bronze_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- After it runs: click "+" above the result → Visualization → Line chart,
# MAGIC -- X = day, Y = events, Group by = event_type. Your first chart!
# MAGIC SELECT DATE(event_date) AS day, event_type, COUNT(*) AS events
# MAGIC FROM bronze_events
# MAGIC WHERE event_type IN ('sent', 'opened', 'clicked')
# MAGIC GROUP BY ALL
# MAGIC ORDER BY day;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q4. Campaigns: how many per segment, cost range, date range?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT target_segment,
# MAGIC        COUNT(*)                 AS campaigns,
# MAGIC        ROUND(SUM(cost), 0)      AS total_cost,
# MAGIC        MIN(start_date)          AS first_start,
# MAGIC        MAX(end_date)            AS last_end
# MAGIC FROM bronze_campaigns
# MAGIC GROUP BY target_segment
# MAGIC ORDER BY campaigns DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Q5. Contacts: which fields could define a *segment* for the Copy Studio?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT segment, industry, COUNT(*) AS contacts
# MAGIC FROM bronze_contacts
# MAGIC GROUP BY ALL
# MAGIC ORDER BY segment, contacts DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC `segment` (6 values) is the natural choice: it's what each campaign targets. `industry`, `country` and
# MAGIC `job_level` can personalise the copy further.
# MAGIC
# MAGIC ### Q6. Does feedback link to campaigns? (needed for "feedback per campaign")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)                                              AS feedback_rows,
# MAGIC        COUNT(DISTINCT f.campaign_id)                         AS campaigns_with_feedback,
# MAGIC        COUNT_IF(c.campaign_id IS NULL)                       AS orphan_feedback,   -- should be 0
# MAGIC        ROUND(AVG(LENGTH(f.feedback_text)), 0)                AS avg_text_length
# MAGIC FROM bronze_raw_feedbacks f
# MAGIC LEFT JOIN bronze_campaigns c USING (campaign_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Which campaigns get the most feedback? Read the texts of the top one.
# MAGIC SELECT c.campaign_id, c.name, COUNT(*) AS feedback_count,
# MAGIC        COLLECT_LIST(f.feedback_text) AS texts
# MAGIC FROM bronze_raw_feedbacks f JOIN bronze_campaigns c USING (campaign_id)
# MAGIC GROUP BY ALL
# MAGIC ORDER BY feedback_count DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Working with the MAP column `metadata`
# MAGIC | Syntax | Returns |
# MAGIC |---|---|
# MAGIC | `metadata['device']` or `element_at(metadata, 'device')` | the value, or NULL if the key is missing |
# MAGIC | `map_keys(metadata)` / `map_values(metadata)` | array of keys / values |
# MAGIC | `size(metadata)` | number of keys |
# MAGIC | `explode(metadata)` | one row per key/value pair (columns `key`, `value`) |

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type, metadata, map_keys(metadata) AS keys, size(metadata) AS n_keys
# MAGIC FROM bronze_events
# MAGIC WHERE event_type IN ('clicked', 'bounced', 'unsubscribed')
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Every key/value combination, per event type: the full "shape" of the semi-structured data
# MAGIC SELECT event_type, key, value, COUNT(*) AS n
# MAGIC FROM bronze_events
# MAGIC LATERAL VIEW explode(metadata) AS key, value
# MAGIC WHERE key <> 'country'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY event_type, key, n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Business question answered from the MAP: which devices do people open emails on?
# MAGIC SELECT metadata['device'] AS device,
# MAGIC        COUNT(*) AS opens,
# MAGIC        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct_of_opens
# MAGIC FROM bronze_events
# MAGIC WHERE event_type = 'opened'
# MAGIC GROUP BY 1
# MAGIC ORDER BY opens DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC `SUM(COUNT(*)) OVER ()` is a **window function**: it adds up all groups' counts without collapsing rows, so
# MAGIC each row can show its percentage of the total. You'll use window functions a lot in Step 4 (7-day trend).
# MAGIC
# MAGIC ### 🔍 A hidden finding: does A/B variant matter?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT metadata['ab_variant'] AS variant,
# MAGIC        COUNT_IF(event_type = 'delivered') AS delivered,
# MAGIC        COUNT_IF(event_type = 'opened')    AS opened,
# MAGIC        ROUND(COUNT_IF(event_type = 'opened') * 100.0 / COUNT_IF(event_type = 'delivered'), 2) AS open_rate_pct
# MAGIC FROM bronze_events
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Variant **B** opens noticeably better. Is that real or luck? Proving it needs a statistical test: a great
# MAGIC Step 12 extension ("A/B test significance engine"). Write the numbers down.
# MAGIC
# MAGIC ## 6 · Data-quality rules
# MAGIC Every rule below should return **0**. In industry these become automated *expectations* that run every day
# MAGIC (Lakeflow Declarative Pipelines has them built in). We'll turn them into tests in Step 4.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM bronze_events)                       AS duplicate_event_ids,
# MAGIC   (SELECT COUNT_IF(event_id IS NULL OR campaign_id IS NULL OR contact_id IS NULL
# MAGIC                    OR event_type IS NULL OR event_date IS NULL) FROM bronze_events)      AS null_keys,
# MAGIC   (SELECT COUNT(*) FROM bronze_events e LEFT ANTI JOIN bronze_campaigns c USING (campaign_id)) AS events_unknown_campaign,
# MAGIC   (SELECT COUNT(*) FROM bronze_events e LEFT ANTI JOIN bronze_contacts  k USING (contact_id))  AS events_unknown_contact,
# MAGIC   (SELECT COUNT(*) FROM bronze_events e JOIN bronze_campaigns c USING (campaign_id)
# MAGIC     WHERE DATE(e.event_date) < c.start_date)                                              AS events_before_campaign_start,
# MAGIC   (SELECT COUNT(*) FROM bronze_events k
# MAGIC     LEFT ANTI JOIN (SELECT campaign_id, contact_id FROM bronze_events WHERE event_type = 'opened') o
# MAGIC       USING (campaign_id, contact_id)
# MAGIC     WHERE k.event_type = 'clicked')                                                       AS clicks_without_open;

# COMMAND ----------

# MAGIC %md
# MAGIC `LEFT ANTI JOIN` = *"rows on the left that have **no** match on the right"*: the cleanest way to find orphans.
# MAGIC
# MAGIC ## 7 · Same question, two languages
# MAGIC SQL and the PySpark DataFrame API compile to the **same execution plan**. Use whichever is clearer: SQL for
# MAGIC aggregations people will read, Python for loops, reusable functions and complex logic.

# COMMAND ----------

from pyspark.sql import functions as F

opens_by_device = (
    spark.table("bronze_events")
    .where(F.col("event_type") == "opened")
    .groupBy(F.col("metadata")["device"].alias("device"))
    .agg(F.count("*").alias("opens"))
    .orderBy(F.desc("opens"))
)
display(opens_by_device)          # same numbers as the SQL in section 5

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · ✅ Checks

# COMMAND ----------

for t in SOURCE_TABLES:
    src_n = spark.table(f"{SRC}.{t}").count()
    bronze_n = spark.table(f"{WORK}.bronze_{t}").count()
    assert src_n == bronze_n, f"{t}: source {src_n} != bronze {bronze_n}"

dq = spark.sql("""
    SELECT (SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM bronze_events) AS dup,
           (SELECT COUNT(*) FROM bronze_events e LEFT ANTI JOIN bronze_campaigns c USING (campaign_id)) AS orphan
""").first()
assert dq["dup"] == 0 and dq["orphan"] == 0, dq

print("✅ Step 2 complete: 5 bronze tables match their sources, no duplicates, no orphans.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your findings (edit this cell: double-click it)
# MAGIC Writing findings down is what you'll present to your mentor on Day 1.
# MAGIC
# MAGIC * Event types and funnel mapping: …
# MAGIC * Date range covered: … to … (… days)
# MAGIC * Busiest day / pattern in the daily chart: …
# MAGIC * Most common open device: … (…%)
# MAGIC * Campaign with the most feedback: … , and the main complaint in its texts: …
# MAGIC * A/B: variant A open rate …%, variant B …%
# MAGIC * Data-quality rules: all 0? …
