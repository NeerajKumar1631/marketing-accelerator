# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold layer: business-ready KPI tables
# MAGIC
# MAGIC **Goal:** build the small, documented tables that the CMO's app, the Genie space and the reconciliation
# MAGIC tests all read. Gold answers business questions directly: no joins, no formulas left for the reader.
# MAGIC
# MAGIC | Gold table | Grain (one row = …) | Used by |
# MAGIC |---|---|---|
# MAGIC | `gold_campaign_performance` | one campaign | App page 2 (leaderboard), Genie |
# MAGIC | `gold_kpi_summary` | one segment, plus an `All Segments` total row | App page 1 (KPI tiles + funnel), Genie |
# MAGIC | `gold_daily_engagement` | one day × segment (plus `All Segments`) | App page 1 (7-day rolling trend), Genie |
# MAGIC | `gold_ab_test_results` | one segment × A/B variant | Genie, Step 12 (significance test) |
# MAGIC
# MAGIC Every formula follows **`docs/kpi_definitions.md`**, and `tests/reconcile.sql` re-computes each number a
# MAGIC different way to prove the app shows the truth (PDF golden rule 4: *numbers must match*).
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | **Ratio of sums, never average of ratios** | sections 1–2 |
# MAGIC | `try_divide` (safe division) and consistent rounding | section 1 |
# MAGIC | **Ranking** with `ROW_NUMBER()` + a minimum-volume rule | section 1 |
# MAGIC | **GROUPING SETS**: per-segment rows *and* a total row in one query | section 2 |
# MAGIC | **Date spine**: no missing days in a time series | section 3 |
# MAGIC | **Rolling windows**: `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` + the `WINDOW` clause | section 3 |
# MAGIC | Comparing to a baseline with a window (`A/B lift`) | section 4 |
# MAGIC | Table properties + comments = a **data product** | section 5 |
# MAGIC
# MAGIC Run **cell by cell** (Shift + Enter).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")


def sql_str(text):
    return text.replace("'", "\\'")


def document(table, table_comment, column_comments):
    """Table comment + one comment per column (Genie reads these in Step 7)."""
    spark.sql(f"COMMENT ON TABLE {table} IS '{sql_str(table_comment)}'")
    for col, txt in column_comments.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{sql_str(txt)}'")


# Comments shared by several tables, so the wording is identical everywhere
FUNNEL_DOCS = {
    "sent": "Distinct contacts the email was sent to.",
    "delivered": "Distinct contacts whose email reached the inbox. Base for open, click, unsubscribe and spam rates.",
    "bounced": "Distinct contacts whose email bounced. sent = delivered + bounced.",
    "opened": "Distinct contacts who opened (unique opens).",
    "clicked": "Distinct contacts who clicked a link (unique clicks).",
    "unsubscribed": "Distinct contacts who unsubscribed.",
    "spam_reports": "Distinct contacts who reported the email as spam.",
    "delivery_rate": "delivered / sent, as a fraction 0-1 rounded to 4 decimals.",
    "bounce_rate": "bounced / sent, fraction 0-1.",
    "open_rate": "opened / delivered, fraction 0-1. Multiply by 100 for %.",
    "click_rate": "Click-through rate (CTR) = clicked / delivered, fraction 0-1.",
    "click_to_open_rate": "CTOR = clicked / opened, fraction 0-1. Measures content quality once opened.",
    "unsubscribe_rate": "unsubscribed / delivered, fraction 0-1.",
    "spam_rate": "spam_reports / delivered, fraction 0-1. Above 0.001 (0.1%) is a deliverability risk.",
    "cost_per_click": "Cost in USD divided by clicked. NULL when there were no clicks.",
}
print("Working in", WORK)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · `gold_campaign_performance`: one row per campaign
# MAGIC
# MAGIC **Counts first, rates last.** We sum the 1/0 flags from `silver_contact_campaign` (one row per contact per
# MAGIC campaign, so a sum = distinct contacts), *then* divide. `try_divide(a, b)` returns `NULL` instead of an error
# MAGIC when `b = 0`; Databricks runs in ANSI mode, where `a / 0` fails the whole query.
# MAGIC
# MAGIC **Rounding.** Rates are stored as fractions rounded to 4 decimals (0.2734 = 27.34%). The app only formats
# MAGIC them, never recalculates, so app = table = reconcile test.
# MAGIC
# MAGIC **Ranking rule** (from the KPI doc): best/worst by click rate, but only campaigns with ≥ 500 delivered
# MAGIC emails are eligible, so a campaign sent to 12 people can't win by luck. `ROW_NUMBER()` (not `RANK()`) plus
# MAGIC `campaign_id` as tie-breaker makes the order **deterministic**: same data, same answer, every run.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_campaign_performance AS
# MAGIC WITH funnel AS (
# MAGIC   SELECT campaign_id,
# MAGIC          SUM(is_sent) AS sent, SUM(is_delivered) AS delivered, SUM(is_bounced) AS bounced,
# MAGIC          SUM(is_opened) AS opened, SUM(is_clicked) AS clicked,
# MAGIC          SUM(is_unsubscribed) AS unsubscribed, SUM(is_spam_report) AS spam_reports
# MAGIC   FROM silver_contact_campaign
# MAGIC   GROUP BY campaign_id
# MAGIC ),
# MAGIC feedback AS (SELECT campaign_id, COUNT(*) AS feedback_count FROM silver_feedbacks GROUP BY campaign_id),
# MAGIC issues   AS (SELECT campaign_id, COUNT(*) AS issue_count    FROM silver_issues    GROUP BY campaign_id),
# MAGIC base AS (
# MAGIC   SELECT
# MAGIC     c.campaign_id, c.campaign_name, c.target_segment, c.subject_line, c.description,
# MAGIC     c.start_date, c.start_week, c.cost, c.subject_exclamations, c.subject_caps_words,
# MAGIC     COALESCE(f.sent, 0) AS sent, COALESCE(f.delivered, 0) AS delivered, COALESCE(f.bounced, 0) AS bounced,
# MAGIC     COALESCE(f.opened, 0) AS opened, COALESCE(f.clicked, 0) AS clicked,
# MAGIC     COALESCE(f.unsubscribed, 0) AS unsubscribed, COALESCE(f.spam_reports, 0) AS spam_reports,
# MAGIC     ROUND(try_divide(f.delivered, f.sent), 4)          AS delivery_rate,
# MAGIC     ROUND(try_divide(f.bounced, f.sent), 4)            AS bounce_rate,
# MAGIC     ROUND(try_divide(f.opened, f.delivered), 4)        AS open_rate,
# MAGIC     ROUND(try_divide(f.clicked, f.delivered), 4)       AS click_rate,
# MAGIC     ROUND(try_divide(f.clicked, f.opened), 4)          AS click_to_open_rate,
# MAGIC     ROUND(try_divide(f.unsubscribed, f.delivered), 4)  AS unsubscribe_rate,
# MAGIC     ROUND(try_divide(f.spam_reports, f.delivered), 4)  AS spam_rate,
# MAGIC     ROUND(try_divide(c.cost, f.clicked), 2)            AS cost_per_click,
# MAGIC     COALESCE(fb.feedback_count, 0)                     AS feedback_count,
# MAGIC     COALESCE(i.issue_count, 0)                         AS issue_count,
# MAGIC     COALESCE(f.delivered, 0) >= 500                    AS eligible_for_ranking
# MAGIC   FROM silver_campaigns c
# MAGIC   LEFT JOIN funnel   f  USING (campaign_id)
# MAGIC   LEFT JOIN feedback fb USING (campaign_id)
# MAGIC   LEFT JOIN issues   i  USING (campaign_id)
# MAGIC ),
# MAGIC ranked AS (
# MAGIC   SELECT *,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY eligible_for_ranking ORDER BY click_rate DESC, campaign_id) AS _best,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY eligible_for_ranking ORDER BY click_rate ASC,  campaign_id) AS _worst
# MAGIC   FROM base
# MAGIC )
# MAGIC SELECT * EXCEPT (_best, _worst),
# MAGIC   CASE WHEN eligible_for_ranking THEN _best  END AS best_rank,
# MAGIC   CASE WHEN eligible_for_ranking THEN _worst END AS worst_rank,
# MAGIC   CASE WHEN NOT eligible_for_ranking THEN 'Too small to rank'
# MAGIC        WHEN _best  <= 5 THEN 'Top 5'
# MAGIC        WHEN _worst <= 5 THEN 'Bottom 5'
# MAGIC        ELSE 'Middle' END                     AS performance_tier,
# MAGIC   current_timestamp()                        AS _processed_at
# MAGIC FROM ranked

# COMMAND ----------

document(f"{WORK}.gold_campaign_performance",
    "Campaign leaderboard: one row per campaign with funnel counts, rates (fractions 0-1), cost per click, "
    "feedback and issue counts, and best/worst rank by click rate. Definitions: docs/kpi_definitions.md.",
    {
        **FUNNEL_DOCS,
        "campaign_id": "Campaign key, e.g. CMP-0042.",
        "campaign_name": "Campaign display name.",
        "target_segment": "Audience segment the campaign was sent to.",
        "subject_line": "Email subject line.",
        "description": "What the campaign was meant to do.",
        "start_date": "First send date.",
        "start_week": "Monday of the start week.",
        "cost": "Total campaign cost in USD.",
        "subject_exclamations": "Number of ! in the subject line.",
        "subject_caps_words": "Number of ALL-CAPS words in the subject line.",
        "feedback_count": "Number of customer feedback messages about this campaign.",
        "issue_count": "Number of support issues linked to this campaign.",
        "eligible_for_ranking": "True if delivered >= 500. Only eligible campaigns get a best/worst rank.",
        "best_rank": "1 = highest click rate among eligible campaigns. NULL if not eligible.",
        "worst_rank": "1 = lowest click rate among eligible campaigns. NULL if not eligible.",
        "performance_tier": "Top 5, Bottom 5, Middle, or Too small to rank (by click rate).",
    })
print("✅ gold_campaign_performance documented")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Look: the leaderboard (this is App page 2)
# MAGIC Notice that the **Bottom 5** are the campaigns with shouty subject lines from Step 3, and they also have the
# MAGIC most feedback. That's the CMO story.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT performance_tier, campaign_id, campaign_name, target_segment, subject_line,
# MAGIC        delivered, ROUND(100 * open_rate, 1) AS open_pct, ROUND(100 * click_rate, 2) AS ctr_pct,
# MAGIC        cost_per_click, feedback_count
# MAGIC FROM gold_campaign_performance
# MAGIC WHERE performance_tier IN ('Top 5', 'Bottom 5')
# MAGIC ORDER BY performance_tier DESC, click_rate DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · `gold_kpi_summary`: KPI tiles per segment + a total row
# MAGIC
# MAGIC ⚠️ **The #1 analytics mistake:** averaging rates. If campaign X has 10% CTR on 100 emails and campaign Y has
# MAGIC 1% on 10,000 emails, the true CTR is (10 + 100) / 10,100 = **1.09%**, not the average (10% + 1%) / 2 = 5.5%.
# MAGIC So we **sum the counts** and divide again (ratio of sums).
# MAGIC
# MAGIC **GROUPING SETS** computes several `GROUP BY`s in one pass: `(target_segment)` gives one row per segment,
# MAGIC `()` gives the grand total. In the total row the segment is `NULL`, so we label it `All Segments`. The app's
# MAGIC segment filter then just picks a row: no maths in the app.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_kpi_summary AS
# MAGIC SELECT
# MAGIC   COALESCE(target_segment, 'All Segments')                    AS segment,
# MAGIC   GROUPING(target_segment) = 1                                AS is_total,
# MAGIC   COUNT(*)                                                    AS campaigns,
# MAGIC   SUM(cost)                                                   AS total_cost,
# MAGIC   SUM(sent) AS sent, SUM(delivered) AS delivered, SUM(bounced) AS bounced,
# MAGIC   SUM(opened) AS opened, SUM(clicked) AS clicked,
# MAGIC   SUM(unsubscribed) AS unsubscribed, SUM(spam_reports) AS spam_reports,
# MAGIC   ROUND(try_divide(SUM(delivered), SUM(sent)), 4)             AS delivery_rate,
# MAGIC   ROUND(try_divide(SUM(bounced), SUM(sent)), 4)               AS bounce_rate,
# MAGIC   ROUND(try_divide(SUM(opened), SUM(delivered)), 4)           AS open_rate,
# MAGIC   ROUND(try_divide(SUM(clicked), SUM(delivered)), 4)          AS click_rate,
# MAGIC   ROUND(try_divide(SUM(clicked), SUM(opened)), 4)             AS click_to_open_rate,
# MAGIC   ROUND(try_divide(SUM(unsubscribed), SUM(delivered)), 4)     AS unsubscribe_rate,
# MAGIC   ROUND(try_divide(SUM(spam_reports), SUM(delivered)), 4)     AS spam_rate,
# MAGIC   ROUND(try_divide(SUM(cost), SUM(clicked)), 2)               AS cost_per_click,
# MAGIC   current_timestamp()                                         AS _processed_at
# MAGIC FROM gold_campaign_performance
# MAGIC GROUP BY GROUPING SETS ((target_segment), ())

# COMMAND ----------

document(f"{WORK}.gold_kpi_summary",
    "Headline email KPIs per segment, plus one row with segment = 'All Segments' for the whole programme. "
    "Rates are ratios of summed counts (never averages of campaign rates).",
    {
        **FUNNEL_DOCS,
        "segment": "Audience segment, or 'All Segments' for the grand total row.",
        "is_total": "True only for the 'All Segments' row.",
        "campaigns": "Number of campaigns.",
        "total_cost": "Total campaign spend in USD.",
    })

display(spark.sql("""
  SELECT segment, campaigns, sent, delivered, opened, clicked,
         ROUND(100 * delivery_rate, 1) AS delivery_pct, ROUND(100 * open_rate, 1) AS open_pct,
         ROUND(100 * click_rate, 2) AS ctr_pct, ROUND(100 * click_to_open_rate, 1) AS ctor_pct, cost_per_click
  FROM gold_kpi_summary ORDER BY is_total DESC, segment"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `gold_daily_engagement`: the 7-day rolling trend
# MAGIC
# MAGIC **Date spine.** If nothing happened on a day, a plain `GROUP BY day` simply has no row for it, and a
# MAGIC "last 7 rows" window would then silently cover 8 or 10 calendar days. So we first generate *every* day
# MAGIC (`sequence(min, max, INTERVAL 1 DAY)` + `explode`), cross join with every segment, then fill gaps with 0.
# MAGIC
# MAGIC **Rolling window.** `SUM(opened) OVER (PARTITION BY segment ORDER BY day ROWS BETWEEN 6 PRECEDING AND
# MAGIC CURRENT ROW)` = opens over today and the 6 days before. The rolling open rate is
# MAGIC `Σ opened_7d / Σ delivered_7d` (ratio of sums again). The `WINDOW w AS (...)` clause names the window once
# MAGIC instead of repeating it 5 times. `days_in_window` shows that the first 6 days have a shorter window.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_daily_engagement AS
# MAGIC WITH days AS (
# MAGIC   SELECT explode(sequence(MIN(event_day), MAX(event_day), INTERVAL 1 DAY)) AS day FROM silver_events
# MAGIC ),
# MAGIC segments AS (
# MAGIC   SELECT DISTINCT segment FROM silver_contacts
# MAGIC   UNION ALL SELECT 'All Segments'
# MAGIC ),
# MAGIC daily AS (
# MAGIC   SELECT e.event_day                          AS day,
# MAGIC          COALESCE(c.segment, 'All Segments')  AS segment,
# MAGIC          COUNT_IF(e.event_type = 'sent')         AS sent,
# MAGIC          COUNT_IF(e.event_type = 'delivered')    AS delivered,
# MAGIC          COUNT_IF(e.event_type = 'bounced')      AS bounced,
# MAGIC          COUNT_IF(e.event_type = 'opened')       AS opened,
# MAGIC          COUNT_IF(e.event_type = 'clicked')      AS clicked,
# MAGIC          COUNT_IF(e.event_type = 'unsubscribed') AS unsubscribed,
# MAGIC          COUNT_IF(e.event_type = 'spam_report')  AS spam_reports
# MAGIC   FROM silver_events e
# MAGIC   JOIN silver_contacts c USING (contact_id)
# MAGIC   GROUP BY GROUPING SETS ((e.event_day, c.segment), (e.event_day))
# MAGIC ),
# MAGIC filled AS (
# MAGIC   SELECT d.day, s.segment,
# MAGIC          COALESCE(x.sent, 0) AS sent, COALESCE(x.delivered, 0) AS delivered, COALESCE(x.bounced, 0) AS bounced,
# MAGIC          COALESCE(x.opened, 0) AS opened, COALESCE(x.clicked, 0) AS clicked,
# MAGIC          COALESCE(x.unsubscribed, 0) AS unsubscribed, COALESCE(x.spam_reports, 0) AS spam_reports
# MAGIC   FROM days d
# MAGIC   CROSS JOIN segments s
# MAGIC   LEFT JOIN daily x ON x.day = d.day AND x.segment = s.segment
# MAGIC )
# MAGIC SELECT *,
# MAGIC   ROUND(try_divide(opened, delivered), 4)                              AS daily_open_rate,
# MAGIC   SUM(delivered) OVER w                                                AS delivered_7d,
# MAGIC   SUM(opened)    OVER w                                                AS opened_7d,
# MAGIC   SUM(clicked)   OVER w                                                AS clicked_7d,
# MAGIC   COUNT(*)       OVER w                                                AS days_in_window,
# MAGIC   ROUND(try_divide(SUM(opened)  OVER w, SUM(delivered) OVER w), 4)     AS rolling_7d_open_rate,
# MAGIC   ROUND(try_divide(SUM(clicked) OVER w, SUM(delivered) OVER w), 4)     AS rolling_7d_click_rate,
# MAGIC   current_timestamp()                                                  AS _processed_at
# MAGIC FROM filled
# MAGIC WINDOW w AS (PARTITION BY segment ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)

# COMMAND ----------

document(f"{WORK}.gold_daily_engagement",
    "Daily email activity per segment (plus 'All Segments'), every calendar day present (zeros on quiet days), "
    "with 7-day rolling open and click rates. Counts are events on the day they happened.",
    {
        "day": "Calendar day.",
        "segment": "Contact segment, or 'All Segments' for the total.",
        "sent": "Emails sent that day.",
        "delivered": "Emails delivered that day.",
        "bounced": "Emails bounced that day.",
        "opened": "First opens that happened that day.",
        "clicked": "First clicks that happened that day.",
        "unsubscribed": "Unsubscribes that day.",
        "spam_reports": "Spam reports that day.",
        "daily_open_rate": "opened / delivered for that single day. Noisy; prefer rolling_7d_open_rate.",
        "delivered_7d": "Delivered over this day and the 6 days before.",
        "opened_7d": "Opened over this day and the 6 days before.",
        "clicked_7d": "Clicked over this day and the 6 days before.",
        "days_in_window": "Days in the rolling window (less than 7 only at the start of the data).",
        "rolling_7d_open_rate": "7-day rolling open rate = opened_7d / delivered_7d, fraction 0-1.",
        "rolling_7d_click_rate": "7-day rolling click rate = clicked_7d / delivered_7d, fraction 0-1.",
    })
print("✅ gold_daily_engagement documented")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Chart it (this is the App page 1 trend)
# MAGIC **+ → Visualization → Line**: X = `day`, Y = `rolling_open_pct` *and* `daily_open_pct`, no group by.
# MAGIC See how the rolling line is smooth while the daily line jumps around: that's why CMOs get the rolling one.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT day,
# MAGIC        ROUND(100 * daily_open_rate, 1)      AS daily_open_pct,
# MAGIC        ROUND(100 * rolling_7d_open_rate, 1) AS rolling_open_pct,
# MAGIC        delivered, opened
# MAGIC FROM gold_daily_engagement
# MAGIC WHERE segment = 'All Segments'
# MAGIC ORDER BY day

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · `gold_ab_test_results`: variant A vs B per segment
# MAGIC To compare B with A *inside each segment*, we put A's open rate on every row of that segment with a window
# MAGIC (`MAX(CASE WHEN ab_variant = 'A' THEN open_rate END) OVER (PARTITION BY segment)`) and subtract.
# MAGIC Whether the lift is **statistically significant** is an industry extension in Step 12.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_ab_test_results AS
# MAGIC WITH by_variant AS (
# MAGIC   SELECT COALESCE(segment, 'All Segments')                       AS segment,
# MAGIC          ab_variant,
# MAGIC          SUM(is_delivered)                                        AS delivered,
# MAGIC          SUM(is_opened)                                           AS opened,
# MAGIC          SUM(is_clicked)                                          AS clicked,
# MAGIC          ROUND(try_divide(SUM(is_opened),  SUM(is_delivered)), 4) AS open_rate,
# MAGIC          ROUND(try_divide(SUM(is_clicked), SUM(is_delivered)), 4) AS click_rate
# MAGIC   FROM silver_contact_campaign
# MAGIC   GROUP BY GROUPING SETS ((segment, ab_variant), (ab_variant))
# MAGIC )
# MAGIC SELECT *,
# MAGIC   ROUND(open_rate - MAX(CASE WHEN ab_variant = 'A' THEN open_rate END) OVER (PARTITION BY segment), 4)
# MAGIC     AS open_rate_lift_vs_a,
# MAGIC   current_timestamp() AS _processed_at
# MAGIC FROM by_variant

# COMMAND ----------

document(f"{WORK}.gold_ab_test_results",
    "A/B test results: one row per segment and variant (A or B), plus 'All Segments'. "
    "open_rate_lift_vs_a is B minus A in fraction points (0 for A itself).",
    {
        "segment": "Contact segment, or 'All Segments'.",
        "ab_variant": "Email variant A or B.",
        "delivered": "Distinct contacts delivered.",
        "opened": "Distinct contacts who opened.",
        "clicked": "Distinct contacts who clicked.",
        "open_rate": "opened / delivered, fraction 0-1.",
        "click_rate": "clicked / delivered, fraction 0-1.",
        "open_rate_lift_vs_a": "This variant's open_rate minus variant A's open_rate in the same segment.",
    })
display(spark.sql("SELECT * EXCEPT (_processed_at) FROM gold_ab_test_results ORDER BY segment, ab_variant"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Turn the tables into a **data product**
# MAGIC Table properties are free-form labels stored with the table. Here we mark the layer, the owning team and
# MAGIC the definitions document. In a real company, a data catalog or governance tool reads these. In Catalog
# MAGIC Explorer you'll see them under **Details → Properties**.

# COMMAND ----------

GOLD_TABLES = ["gold_campaign_performance", "gold_kpi_summary", "gold_daily_engagement", "gold_ab_test_results"]
for t in GOLD_TABLES:
    spark.sql(f"""ALTER TABLE {t} SET TBLPROPERTIES (
                    'layer' = 'gold',
                    'owner_team' = 'marketing-analytics',
                    'kpi_definitions' = 'docs/kpi_definitions.md',
                    'reconciled_by' = 'tests/reconcile.sql')""")
print("✅ properties set on", ", ".join(GOLD_TABLES))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · ✅ Quick checks (the full proof is `tests/reconcile.sql`)

# COMMAND ----------

total = spark.sql("SELECT * FROM gold_kpi_summary WHERE is_total").first()
seg_sum = spark.sql("SELECT SUM(sent) AS s, SUM(clicked) AS c FROM gold_kpi_summary WHERE NOT is_total").first()
events = {r["event_type"]: r["n"] for r in
          spark.sql("SELECT event_type, COUNT(*) AS n FROM silver_events GROUP BY event_type").collect()}
daily_opened = spark.sql("SELECT SUM(opened) AS o FROM gold_daily_engagement WHERE segment = 'All Segments'").first()["o"]
spine = spark.sql("""SELECT COUNT(DISTINCT day) AS days, DATEDIFF(MAX(day), MIN(day)) + 1 AS expected
                     FROM gold_daily_engagement""").first()

assert spark.table("gold_campaign_performance").count() == 100
assert (total["sent"], total["clicked"]) == (seg_sum["s"], seg_sum["c"]), "segments don't add up to the total"
assert total["sent"] == events["sent"] and total["opened"] == events["opened"], "gold total != silver events"
assert daily_opened == events["opened"], "daily trend loses opens"
assert spine["days"] == spine["expected"], "date spine has gaps"

bottom = sorted(r["campaign_id"] for r in
                spark.sql("SELECT campaign_id FROM gold_campaign_performance WHERE performance_tier = 'Bottom 5'").collect())
print("Bottom 5 by click rate:", bottom)
print("As designed (the shouty campaigns)?", bottom == ["CMP-0007", "CMP-0023", "CMP-0042", "CMP-0058", "CMP-0081"])
print(f"\nAll segments: sent {total['sent']:,} · open rate {100 * total['open_rate']:.1f}% · "
      f"CTR {100 * total['click_rate']:.2f}% · CTOR {100 * total['click_to_open_rate']:.1f}%")
print("✅ Step 4 notebook complete. Now run tests/reconcile.sql")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your notes (double-click to edit)
# MAGIC * All segments: open rate …%, CTR …%, CTOR …%, cost per click $…
# MAGIC * Best segment by CTR: … (…%) · worst: … (…%)
# MAGIC * Top 5 campaigns: … · Bottom 5: …
# MAGIC * A/B: B beats A by … points overall
# MAGIC * reconcile.sql: … of … checks PASS
