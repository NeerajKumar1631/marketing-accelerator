# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver layer: clean, validate, flatten
# MAGIC
# MAGIC **Goal:** turn the raw Bronze copies into **trusted, typed, documented** tables that every KPI, AI step and
# MAGIC app page will read from. Bronze = "what we received". Silver = "what we believe is true".
# MAGIC
# MAGIC ```
# MAGIC bronze_events ──► dedup + validate ──► silver_events            (good rows, MAP flattened into columns)
# MAGIC                                   └──► silver_events_quarantine (bad rows + the reason, never silently dropped)
# MAGIC silver_events ──► pivot ──► silver_contact_campaign             (1 row per contact per campaign: the funnel)
# MAGIC bronze_campaigns / contacts / raw_feedbacks / raw_issues ──► silver_* (typed, trimmed, enriched)
# MAGIC ```
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | **Deduplication** with a window function (`row_number() OVER (PARTITION BY ...)`) | section 1 |
# MAGIC | **Flattening a MAP** into typed columns (and the ANSI-mode `getItem` vs `element_at` gotcha) | section 1 |
# MAGIC | **Quarantine pattern**: bad rows go to a side table with a reason | section 1 |
# MAGIC | Delta **CHECK constraints**: the table itself refuses bad data | section 2 |
# MAGIC | **Liquid clustering** + `OPTIMIZE`: fast reads without manual partitions | section 3 |
# MAGIC | **CTAS** (`CREATE OR REPLACE TABLE ... AS SELECT`) in SQL | sections 4–6 |
# MAGIC | **Feature columns** (subject-line shouting, tenure) for later AI and analysis | sections 4–5 |
# MAGIC | **Unity Catalog tags** on PII columns | section 5 |
# MAGIC | **Pivoting events into a funnel** with conditional aggregation | section 6 |
# MAGIC | **Table grain**: saying exactly what one row means | section 6 |
# MAGIC | Table + **column comments** (Genie reads them in Step 7) | every section |
# MAGIC
# MAGIC Run **cell by cell** (Shift + Enter).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")

EVENT_TYPES = ["sent", "delivered", "bounced", "opened", "clicked", "unsubscribed", "spam_report"]


def sql_str(text):
    """Make text safe to put inside '...' in SQL (escape single quotes)."""
    return text.replace("'", "\\'")


def document(table, table_comment, column_comments):
    """Add a table comment and one comment per column. Genie, Catalog Explorer and your tutors all read these."""
    spark.sql(f"COMMENT ON TABLE {table} IS '{sql_str(table_comment)}'")
    for col, txt in column_comments.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{sql_str(txt)}'")


def drop_constraints(table, names):
    """CHECK constraints must be dropped before an overwrite that changes the schema; we re-add them after."""
    if spark.catalog.tableExists(table):
        for n in names:
            spark.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {n}")


print("Working in", WORK)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · `silver_events`: dedup, validate, flatten (PySpark)
# MAGIC
# MAGIC **Deduplication.** Real event feeds resend the same event (retries, replays). Our business rule: *a contact
# MAGIC can have each event type at most once per campaign* (you proved this in Step 2, Q2). If a duplicate ever
# MAGIC arrives, we keep the **earliest** one. The tool for "keep one row per group" is a window function:
# MAGIC `row_number() OVER (PARTITION BY campaign_id, contact_id, event_type ORDER BY event_ts)` → keep `rn = 1`.
# MAGIC
# MAGIC **Validation.** Each row gets a `dq_issue`: `NULL` if fine, otherwise the *first* problem found. Good rows go
# MAGIC to `silver_events`, bad rows to `silver_events_quarantine`. We never silently drop data: an auditor can always
# MAGIC ask "what did you throw away, and why?".
# MAGIC
# MAGIC **Flattening the MAP.** `metadata['device']` is flexible but untyped and undocumented. In Silver, each key we
# MAGIC care about becomes a real column. ⚠️ Gotcha: Databricks runs in **ANSI mode**, where
# MAGIC `element_at(map, 'missing_key')` *throws an error*, but `map['key']` / `.getItem('key')` returns `NULL`.
# MAGIC Since every event type has different keys, we must use `getItem`.

# COMMAND ----------

bronze_events = spark.table("bronze_events")
known_campaigns = spark.table("bronze_campaigns").select("campaign_id", F.lit(True).alias("_campaign_ok"))
known_contacts = spark.table("bronze_contacts").select("contact_id", F.lit(True).alias("_contact_ok"))

dedup_window = Window.partitionBy("campaign_id", "contact_id", "event_type").orderBy("event_date", "event_id")
meta = F.col("metadata")

checked = (
    bronze_events
    .withColumn("_rn", F.row_number().over(dedup_window))
    .join(F.broadcast(known_campaigns), "campaign_id", "left")   # broadcast = ship the small table to every worker
    .join(F.broadcast(known_contacts), "contact_id", "left")
    .withColumn("dq_issue",
        F.when(F.col("event_id").isNull() | F.col("campaign_id").isNull() | F.col("contact_id").isNull(), "null_key")
         .when(~F.col("event_type").isin(EVENT_TYPES), "unknown_event_type")
         .when(F.col("event_date").isNull(), "missing_timestamp")
         .when(F.col("_campaign_ok").isNull(), "unknown_campaign")
         .when(F.col("_contact_ok").isNull(), "unknown_contact")
         .when(F.col("_rn") > 1, "duplicate"))
)

silver_events = (
    checked.where(F.col("dq_issue").isNull())
    .select(
        "event_id", "campaign_id", "contact_id", "event_type",
        F.col("event_date").alias("event_ts"),
        F.to_date("event_date").alias("event_day"),
        F.hour("event_date").alias("event_hour"),
        meta.getItem("ab_variant").alias("ab_variant"),
        meta.getItem("device").alias("device"),
        meta.getItem("email_client").alias("email_client"),
        meta.getItem("link_id").alias("link_id"),
        meta.getItem("bounce_type").alias("bounce_type"),
        meta.getItem("reason").alias("unsub_reason"),
        meta.getItem("country").alias("country"),
        "metadata",                                   # keep the original MAP for auditing
        F.current_timestamp().alias("_processed_at"),
    )
)

quarantine = (
    checked.where(F.col("dq_issue").isNotNull())
    .select("event_id", "campaign_id", "contact_id", "event_type", "event_date", "metadata", "dq_issue",
            F.current_timestamp().alias("_quarantined_at"))
)

EVENT_CONSTRAINTS = ["valid_event_type", "keys_present"]
drop_constraints(f"{WORK}.silver_events", EVENT_CONSTRAINTS)

(silver_events.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{WORK}.silver_events"))
(quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{WORK}.silver_events_quarantine"))

print("silver_events:", spark.table("silver_events").count(),
      "| quarantine:", spark.table("silver_events_quarantine").count())

# COMMAND ----------

document(f"{WORK}.silver_events",
    "Cleaned email events: one row per event, deduplicated (one event type per contact per campaign), "
    "validated against campaigns and contacts, metadata MAP flattened into columns. Source: bronze_events.",
    {
        "event_id": "Unique event key (hash of campaign, contact and event type).",
        "campaign_id": "Campaign the email belongs to. Joins to silver_campaigns.campaign_id.",
        "contact_id": "Recipient. Joins to silver_contacts.contact_id.",
        "event_type": "One of: sent, delivered, bounced, opened, clicked, unsubscribed, spam_report.",
        "event_ts": "When the event happened (timestamp).",
        "event_day": "Calendar date of the event. Use for daily trends and 7-day rolling metrics.",
        "event_hour": "Hour of day 0-23. Useful for send-time analysis.",
        "ab_variant": "A/B test variant the contact received: A or B. Present on every event.",
        "device": "mobile, desktop or tablet. Only on opened and clicked events.",
        "email_client": "Gmail, Apple Mail, Outlook or Other. On opened, clicked and spam_report events.",
        "link_id": "Which link was clicked (cta_main, product_1, product_2, footer_blog). Only on clicked events.",
        "bounce_type": "soft or hard. Only on bounced events.",
        "unsub_reason": "Why the contact unsubscribed. Only on unsubscribed events.",
        "country": "Contact country at send time. Only on sent and delivered events.",
        "metadata": "Original semi-structured MAP from the source, kept for auditing.",
        "_processed_at": "When this pipeline wrote the row (technical column).",
    })
document(f"{WORK}.silver_events_quarantine",
    "Events that failed validation, with the reason in dq_issue. Should be empty; check it after every load.",
    {"dq_issue": "First rule the row failed: null_key, unknown_event_type, missing_timestamp, "
                 "unknown_campaign, unknown_contact or duplicate."})
print("✅ comments added")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Look at the result
# MAGIC Notice how most of the flattened columns are `NULL` for most rows: `device` only exists on opens and
# MAGIC clicks, `bounce_type` only on bounces. That's correct and expected: the comments say so.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_type,
# MAGIC        COUNT(*)            AS events,
# MAGIC        COUNT(ab_variant)   AS has_ab_variant,
# MAGIC        COUNT(device)       AS has_device,
# MAGIC        COUNT(email_client) AS has_email_client,
# MAGIC        COUNT(link_id)      AS has_link_id,
# MAGIC        COUNT(bounce_type)  AS has_bounce_type,
# MAGIC        COUNT(unsub_reason) AS has_unsub_reason,
# MAGIC        COUNT(country)      AS has_country
# MAGIC FROM silver_events
# MAGIC GROUP BY event_type
# MAGIC ORDER BY events DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · CHECK constraints: make the table defend itself
# MAGIC Our pipeline validates data, but someone could still `INSERT` bad rows by hand later. A Delta **CHECK
# MAGIC constraint** is a rule stored *in the table*: any write that breaks it fails completely (nothing is written).
# MAGIC The next cell adds two rules, then deliberately tries to insert a bad row to prove the rule works.

# COMMAND ----------

drop_constraints(f"{WORK}.silver_events", EVENT_CONSTRAINTS)   # makes this cell safe to re-run
spark.sql(f"""ALTER TABLE silver_events ADD CONSTRAINT valid_event_type
              CHECK (event_type IN ({", ".join(f"'{t}'" for t in EVENT_TYPES)}))""")
spark.sql("""ALTER TABLE silver_events ADD CONSTRAINT keys_present
             CHECK (event_id IS NOT NULL AND campaign_id IS NOT NULL AND contact_id IS NOT NULL)""")

try:
    spark.sql("""INSERT INTO silver_events (event_id, campaign_id, contact_id, event_type)
                 VALUES ('TEST-BAD-ROW', 'CMP-0001', 'C00001', 'clickd')""")   # typo on purpose
    print("⚠️ The bad row was accepted: the constraint is missing!")
except Exception as e:
    print("✅ Delta rejected the bad row:\n  ", str(e).splitlines()[0][:250])
finally:
    spark.sql("DELETE FROM silver_events WHERE event_id = 'TEST-BAD-ROW'")   # safety net, normally deletes 0 rows

display(spark.sql("SHOW TBLPROPERTIES silver_events").where("key LIKE 'delta.constraints%'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Liquid clustering + OPTIMIZE
# MAGIC Delta stores a table as many Parquet files. If the rows for `CMP-0042` are spread over every file, a query
# MAGIC for that campaign must open every file. **Liquid clustering** keeps rows with similar `campaign_id` /
# MAGIC `event_day` values together, so Delta can **skip** files that can't contain the answer.
# MAGIC * `CLUSTER BY (...)`: declare the columns you filter on most.
# MAGIC * `OPTIMIZE`: rewrite the files so they follow that layout (also merges many small files into fewer big ones).
# MAGIC * It replaces the older `PARTITIONED BY` + `ZORDER` approach, and you can change the keys later.
# MAGIC
# MAGIC At 200k rows you won't feel a difference; at 2 billion rows this is the difference between seconds and minutes.

# COMMAND ----------

try:
    spark.sql("ALTER TABLE silver_events CLUSTER BY (campaign_id, event_day)")
    display(spark.sql("OPTIMIZE silver_events"))
    print("✅ clustered and optimized")
except Exception as e:
    print("ℹ️ Clustering not available here, skipping (not needed for this project):", str(e).splitlines()[0][:200])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · `silver_campaigns` (SQL CTAS) with feature columns
# MAGIC `CREATE OR REPLACE TABLE ... AS SELECT` (CTAS) builds a table from a query in one statement, and re-running
# MAGIC it replaces the table atomically (readers never see a half-written table).
# MAGIC
# MAGIC We also add **feature columns**: facts derived from raw fields that later steps need. Step 2 showed that the
# MAGIC weakest campaigns have *shouty* subject lines, so we measure that: how many `!`, how many ALL-CAPS words.
# MAGIC Step 6 will use the same signals as guardrails for AI-generated copy.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_campaigns AS
# MAGIC SELECT
# MAGIC   campaign_id,
# MAGIC   TRIM(name)                                                    AS campaign_name,
# MAGIC   TRIM(description)                                             AS description,
# MAGIC   TRIM(subject_line)                                            AS subject_line,
# MAGIC   channel,
# MAGIC   target_segment,
# MAGIC   CAST(planned_audience AS INT)                                 AS planned_audience,
# MAGIC   CAST(cost AS DECIMAL(12, 2))                                  AS cost,
# MAGIC   CAST(start_date AS DATE)                                      AS start_date,
# MAGIC   CAST(end_date AS DATE)                                        AS end_date,
# MAGIC   DATEDIFF(end_date, start_date)                                AS duration_days,
# MAGIC   CAST(DATE_TRUNC('WEEK', start_date) AS DATE)                  AS start_week,
# MAGIC   LENGTH(subject_line)                                          AS subject_length,
# MAGIC   LENGTH(subject_line) - LENGTH(REPLACE(subject_line, '!', '')) AS subject_exclamations,
# MAGIC   SIZE(FILTER(SPLIT(subject_line, ' '), w -> w RLIKE '^[A-Z]{3,}[!.,]*$')) AS subject_caps_words,
# MAGIC   current_timestamp()                                           AS _processed_at
# MAGIC FROM bronze_campaigns

# COMMAND ----------

document(f"{WORK}.silver_campaigns",
    "Email campaigns, one row per campaign, typed and trimmed, with subject-line features. Source: bronze_campaigns.",
    {
        "campaign_id": "Campaign key, e.g. CMP-0042.",
        "campaign_name": "Display name of the campaign (topic plus start date).",
        "description": "What the campaign was meant to do. Used as context for AI copy generation.",
        "subject_line": "Email subject line that was sent.",
        "channel": "Delivery channel.",
        "target_segment": "Audience segment the campaign was sent to. Joins to silver_contacts.segment.",
        "planned_audience": "Planned number of recipients.",
        "cost": "Total campaign cost in USD. Used for cost per click and ROI.",
        "start_date": "First send date.",
        "end_date": "Last day of the campaign window (start_date + 7).",
        "duration_days": "Days between start_date and end_date.",
        "start_week": "Monday of the week the campaign started. Use for weekly grouping.",
        "subject_length": "Number of characters in the subject line.",
        "subject_exclamations": "Number of ! characters in the subject line. High values signal spammy copy.",
        "subject_caps_words": "Number of ALL-CAPS words (3+ letters) in the subject line. High values signal shouting.",
    })

display(spark.sql("""
    SELECT campaign_id, campaign_name, subject_line, subject_exclamations, subject_caps_words
    FROM silver_campaigns ORDER BY subject_caps_words + subject_exclamations DESC LIMIT 8"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · `silver_contacts` + a PII tag
# MAGIC `email` and `first_name` are **PII** (personally identifiable information), even though ours are fake.
# MAGIC Tagging the column in Unity Catalog makes it searchable ("show me every PII column in the company") and is
# MAGIC the first step to masking it (Step 12: column masks). Free Edition may not allow tags; the cell then just
# MAGIC skips that part.
# MAGIC
# MAGIC `tenure_days` is measured against a **fixed date** (the end of our data), not `current_date()`. Otherwise the
# MAGIC numbers would change every day you re-run the notebook and `reconcile.sql` would drift.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_contacts AS
# MAGIC SELECT
# MAGIC   contact_id,
# MAGIC   TRIM(first_name)                              AS first_name,
# MAGIC   LOWER(TRIM(email))                            AS email,
# MAGIC   SPLIT_PART(LOWER(TRIM(email)), '@', 2)        AS email_domain,
# MAGIC   segment,
# MAGIC   country,
# MAGIC   industry,
# MAGIC   job_level,
# MAGIC   CAST(signup_date AS DATE)                     AS signup_date,
# MAGIC   DATEDIFF(DATE'2026-11-30', signup_date)       AS tenure_days,
# MAGIC   CAST(opted_in AS BOOLEAN)                     AS opted_in,
# MAGIC   current_timestamp()                           AS _processed_at
# MAGIC FROM bronze_contacts

# COMMAND ----------

document(f"{WORK}.silver_contacts",
    "Email contacts, one row per contact. Synthetic people with example.com emails. Contains PII columns (email, first_name).",
    {
        "contact_id": "Contact key, e.g. C00042.",
        "first_name": "First name (PII). Used to personalise email copy.",
        "email": "Email address, lower-cased (PII). Never show in the app.",
        "email_domain": "Domain part of the email address.",
        "segment": "Marketing segment: New Subscribers, Loyal Customers, Lapsed Customers, Enterprise Leads, SMB Leads or Students.",
        "country": "Contact country.",
        "industry": "Industry the contact works in.",
        "job_level": "Seniority of the contact.",
        "signup_date": "Date the contact subscribed.",
        "tenure_days": "Days between signup_date and 2026-11-30 (end of the data period).",
        "opted_in": "True if the contact consented to marketing email.",
    })

try:
    spark.sql("ALTER TABLE silver_contacts ALTER COLUMN email SET TAGS ('pii' = 'email')")
    spark.sql("ALTER TABLE silver_contacts ALTER COLUMN first_name SET TAGS ('pii' = 'name')")
    print("✅ PII tags added (see Catalog → silver_contacts → columns)")
except Exception as e:
    print("ℹ️ Tags not available here, skipping:", str(e).splitlines()[0][:200])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · `silver_contact_campaign`: the funnel, one row per contact per campaign
# MAGIC Every KPI in the PDF (open rate, CTR, funnel) counts **distinct contacts per campaign**. Instead of counting
# MAGIC events again and again, we **pivot** the events once: each (campaign, contact) pair becomes one row with
# MAGIC yes/no flags for every funnel stage. This uses **conditional aggregation**: `MAX(CASE WHEN ... THEN 1 ELSE 0 END)`.
# MAGIC
# MAGIC **Grain** = what exactly one row means. Writing it down prevents the most common analytics bug: double
# MAGIC counting after a join. Grain here: *one row per contact who was sent a campaign*.
# MAGIC
# MAGIC We also copy the contact's `segment` onto each row (**denormalising**) so the app and Genie don't need a join.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_contact_campaign AS
# MAGIC WITH per_pair AS (
# MAGIC   SELECT
# MAGIC     campaign_id,
# MAGIC     contact_id,
# MAGIC     MAX(ab_variant)                                                      AS ab_variant,
# MAGIC     MAX(CASE WHEN event_type = 'sent'         THEN 1 ELSE 0 END)         AS is_sent,
# MAGIC     MAX(CASE WHEN event_type = 'delivered'    THEN 1 ELSE 0 END)         AS is_delivered,
# MAGIC     MAX(CASE WHEN event_type = 'bounced'      THEN 1 ELSE 0 END)         AS is_bounced,
# MAGIC     MAX(CASE WHEN event_type = 'opened'       THEN 1 ELSE 0 END)         AS is_opened,
# MAGIC     MAX(CASE WHEN event_type = 'clicked'      THEN 1 ELSE 0 END)         AS is_clicked,
# MAGIC     MAX(CASE WHEN event_type = 'unsubscribed' THEN 1 ELSE 0 END)         AS is_unsubscribed,
# MAGIC     MAX(CASE WHEN event_type = 'spam_report'  THEN 1 ELSE 0 END)         AS is_spam_report,
# MAGIC     MIN(CASE WHEN event_type = 'sent'      THEN event_ts END)            AS sent_ts,
# MAGIC     MIN(CASE WHEN event_type = 'delivered' THEN event_ts END)            AS delivered_ts,
# MAGIC     MIN(CASE WHEN event_type = 'opened'    THEN event_ts END)            AS opened_ts,
# MAGIC     MIN(CASE WHEN event_type = 'clicked'   THEN event_ts END)            AS clicked_ts,
# MAGIC     MAX(CASE WHEN event_type = 'opened'    THEN device END)              AS open_device,
# MAGIC     MAX(CASE WHEN event_type = 'clicked'   THEN link_id END)             AS clicked_link,
# MAGIC     MAX(CASE WHEN event_type = 'bounced'   THEN bounce_type END)         AS bounce_type
# MAGIC   FROM silver_events
# MAGIC   GROUP BY campaign_id, contact_id
# MAGIC )
# MAGIC SELECT
# MAGIC   p.*,
# MAGIC   ROUND((UNIX_TIMESTAMP(opened_ts) - UNIX_TIMESTAMP(delivered_ts)) / 3600.0, 2) AS hours_to_open,
# MAGIC   ROUND((UNIX_TIMESTAMP(clicked_ts) - UNIX_TIMESTAMP(opened_ts)) / 60.0, 1)     AS minutes_open_to_click,
# MAGIC   c.segment,
# MAGIC   c.country,
# MAGIC   current_timestamp()                                                           AS _processed_at
# MAGIC FROM per_pair p
# MAGIC JOIN silver_contacts c USING (contact_id)
# MAGIC WHERE p.is_sent = 1

# COMMAND ----------

document(f"{WORK}.silver_contact_campaign",
    "Email funnel at contact level. Grain: one row per contact per campaign they were sent. "
    "Flags are 1/0. Sum a flag to count distinct contacts for that funnel stage. Source: silver_events.",
    {
        "campaign_id": "Campaign key. Joins to silver_campaigns.",
        "contact_id": "Contact key. Joins to silver_contacts.",
        "ab_variant": "A/B variant this contact received (A or B).",
        "is_sent": "1 if the email was sent (always 1 in this table).",
        "is_delivered": "1 if the email reached the inbox. Denominator for open rate and CTR.",
        "is_bounced": "1 if the email bounced. is_delivered + is_bounced = 1.",
        "is_opened": "1 if the contact opened the email (unique open).",
        "is_clicked": "1 if the contact clicked a link (unique click). Implies is_opened = 1.",
        "is_unsubscribed": "1 if the contact unsubscribed after this email.",
        "is_spam_report": "1 if the contact marked the email as spam.",
        "sent_ts": "When the email was sent.",
        "delivered_ts": "When the email was delivered.",
        "opened_ts": "First open time.",
        "clicked_ts": "First click time.",
        "open_device": "Device used to open (mobile, desktop, tablet).",
        "clicked_link": "Link clicked.",
        "bounce_type": "soft or hard, when bounced.",
        "hours_to_open": "Hours from delivery to first open.",
        "minutes_open_to_click": "Minutes from first open to first click.",
        "segment": "Contact segment (copied from silver_contacts).",
        "country": "Contact country (copied from silver_contacts).",
    })
print("✅ silver_contact_campaign documented")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Your first funnel from Silver
# MAGIC `SUM(is_opened)` = number of distinct contacts who opened, because the table has one row per contact per
# MAGIC campaign. That's why the grain matters. Make it a chart: **+ → Visualization → Funnel** (or Bar),
# MAGIC stage on X, contacts on Y.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH totals AS (
# MAGIC   SELECT SUM(is_sent) AS sent, SUM(is_delivered) AS delivered, SUM(is_opened) AS opened, SUM(is_clicked) AS clicked
# MAGIC   FROM silver_contact_campaign
# MAGIC ),
# MAGIC stages AS (   -- STACK turns 4 columns into 4 rows (an "unpivot")
# MAGIC   SELECT STACK(4, 1, 'sent', sent, 2, 'delivered', delivered, 3, 'opened', opened, 4, 'clicked', clicked)
# MAGIC          AS (step, stage, contacts)
# MAGIC   FROM totals
# MAGIC )
# MAGIC SELECT step, stage, contacts,
# MAGIC        ROUND(100.0 * contacts / FIRST_VALUE(contacts) OVER (ORDER BY step), 1) AS pct_of_sent
# MAGIC FROM stages
# MAGIC ORDER BY step

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · `silver_feedbacks` and `silver_issues`
# MAGIC Text cleaning before AI: trim, collapse repeated spaces, drop empty texts, and add a word count. Clean input
# MAGIC means more consistent AI output in Step 5 (and fewer tokens = lower cost).
# MAGIC
# MAGIC The **answer key** (`raw_feedbacks_labels`) is deliberately *not* brought into Silver: it stays in `source`
# MAGIC and is only used in Step 5 to measure AI accuracy. Mixing labels into the data the AI sees would be cheating
# MAGIC ("data leakage").

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE silver_feedbacks AS
# MAGIC SELECT
# MAGIC   f.feedback_id,
# MAGIC   f.campaign_id,
# MAGIC   c.campaign_name,
# MAGIC   f.contact_id,
# MAGIC   REGEXP_REPLACE(TRIM(f.feedback_text), '\\s+', ' ')                          AS feedback_text,
# MAGIC   SIZE(SPLIT(TRIM(f.feedback_text), '\\s+'))                                  AS word_count,
# MAGIC   f.source,
# MAGIC   f.created_at,
# MAGIC   CAST(f.created_at AS DATE)                                                  AS created_day,
# MAGIC   current_timestamp()                                                         AS _processed_at
# MAGIC FROM bronze_raw_feedbacks f
# MAGIC JOIN silver_campaigns c USING (campaign_id)
# MAGIC WHERE f.feedback_text IS NOT NULL AND TRIM(f.feedback_text) <> '';
# MAGIC
# MAGIC CREATE OR REPLACE TABLE silver_issues AS
# MAGIC SELECT
# MAGIC   i.issue_id,
# MAGIC   i.campaign_id,
# MAGIC   c.campaign_name,
# MAGIC   i.contact_id,
# MAGIC   REGEXP_REPLACE(TRIM(i.issue_text), '\\s+', ' ')                             AS issue_text,
# MAGIC   LOWER(i.status)                                                             AS status,
# MAGIC   i.created_at,
# MAGIC   CAST(i.created_at AS DATE)                                                  AS created_day,
# MAGIC   current_timestamp()                                                         AS _processed_at
# MAGIC FROM bronze_raw_issues i
# MAGIC JOIN silver_campaigns c USING (campaign_id)
# MAGIC WHERE i.issue_text IS NOT NULL AND TRIM(i.issue_text) <> '';

# COMMAND ----------

document(f"{WORK}.silver_feedbacks",
    "Customer feedback about campaigns, one row per feedback, cleaned text. Input for AI sentiment and theme "
    "classification in Step 5. Source: bronze_raw_feedbacks.",
    {
        "feedback_id": "Feedback key, e.g. FB-0001.",
        "campaign_id": "Campaign the feedback is about.",
        "campaign_name": "Campaign display name (copied from silver_campaigns).",
        "contact_id": "Contact who wrote the feedback.",
        "feedback_text": "Cleaned free text (trimmed, single spaces).",
        "word_count": "Number of words in feedback_text.",
        "source": "Where the feedback came from: email reply, survey or web form.",
        "created_at": "When the feedback was submitted.",
        "created_day": "Date the feedback was submitted.",
    })
document(f"{WORK}.silver_issues",
    "Customer support issues linked to campaigns, one row per issue, cleaned text. Source: bronze_raw_issues.",
    {
        "issue_id": "Issue key, e.g. ISS-0001.",
        "campaign_id": "Campaign the issue relates to.",
        "campaign_name": "Campaign display name.",
        "contact_id": "Contact who raised the issue.",
        "issue_text": "Cleaned issue description.",
        "status": "open, in_progress or resolved.",
        "created_at": "When the issue was raised.",
        "created_day": "Date the issue was raised.",
    })
print("✅ feedback and issues documented")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · ✅ Checks
# MAGIC These asserts are your **contract**: if any fails, something upstream changed and nothing downstream should
# MAGIC be trusted. In Step 10 this notebook runs as a Job, and a failed assert stops the Job before bad numbers
# MAGIC reach the CMO.

# COMMAND ----------

n = lambda t: spark.table(t).count()

bronze_n, silver_n, quarantine_n = n("bronze_events"), n("silver_events"), n("silver_events_quarantine")
assert silver_n + quarantine_n == bronze_n, "Rows lost between bronze and silver!"
assert quarantine_n == 0, f"{quarantine_n} rows in quarantine: inspect silver_events_quarantine"

f = spark.sql("""
  SELECT COUNT(*)                                        AS pairs,
         SUM(is_delivered + is_bounced) - COUNT(*)       AS delivered_bounced_mismatch,
         SUM(CASE WHEN is_clicked > is_opened THEN 1 END)    AS clicks_without_open,
         SUM(CASE WHEN is_opened > is_delivered THEN 1 END)  AS opens_without_delivery,
         SUM(CASE WHEN hours_to_open < 0 THEN 1 END)         AS negative_hours,
         SUM(CASE WHEN segment IS NULL THEN 1 END)           AS missing_segment
  FROM silver_contact_campaign""").first()

events_by_type = {r["event_type"]: r["n"] for r in
                  spark.sql("SELECT event_type, COUNT(*) AS n FROM silver_events GROUP BY event_type").collect()}
funnel = spark.sql("""SELECT SUM(is_sent) s, SUM(is_delivered) d, SUM(is_opened) o, SUM(is_clicked) c
                      FROM silver_contact_campaign""").first()

assert f["pairs"] == events_by_type["sent"], "silver_contact_campaign should have one row per sent email"
assert f["delivered_bounced_mismatch"] == 0, "every sent email must be delivered XOR bounced"
assert not f["clicks_without_open"] and not f["opens_without_delivery"], "funnel order broken"
assert not f["negative_hours"] and not f["missing_segment"], f
assert (funnel["d"], funnel["o"], funnel["c"]) == (events_by_type["delivered"], events_by_type["opened"],
                                                    events_by_type["clicked"]), "pivot does not match event counts"
assert n("silver_campaigns") == 100 and n("silver_contacts") == 20000
assert n("silver_feedbacks") == n("bronze_raw_feedbacks") and n("silver_issues") == n("bronze_raw_issues")

for t in ["silver_events", "silver_events_quarantine", "silver_contact_campaign", "silver_campaigns",
          "silver_contacts", "silver_feedbacks", "silver_issues"]:
    print(f"  {t:<28} {n(t):>8,}")
print(f"\nFunnel: sent {funnel['s']:,} → delivered {funnel['d']:,} → opened {funnel['o']:,} → clicked {funnel['c']:,}")
print("✅ Step 3 complete: Silver tables are clean, validated, documented and reconcile with the events.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your notes (double-click to edit)
# MAGIC * Rows in silver_events: … (same as bronze? …) · quarantine: …
# MAGIC * Rows in silver_contact_campaign: … (= number of sent events? …)
# MAGIC * Overall: delivered …% of sent, opened …% of delivered, clicked …% of delivered
# MAGIC * The 3 campaigns with the most shouty subject lines: …
# MAGIC * One thing that surprised me: …
