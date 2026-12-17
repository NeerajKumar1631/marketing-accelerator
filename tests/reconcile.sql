-- Databricks notebook source
-- MAGIC %md
-- MAGIC # tests/reconcile.sql · Do the app's numbers tell the truth?
-- MAGIC
-- MAGIC PDF golden rule 4: *"Numbers must match `reconcile.sql`."* Every KPI the app shows is read from a Gold
-- MAGIC table. This test **re-computes each one a different way**, straight from `silver_events` (raw events,
-- MAGIC not the Gold or pivot tables), and compares. If a Gold formula, join or filter is wrong, the two paths
-- MAGIC disagree and the test fails.
-- MAGIC
-- MAGIC * `expected` = independent re-computation from `silver_events` / `silver_campaigns`
-- MAGIC * `actual` = what the Gold table (and therefore the app) says
-- MAGIC * `app_page` = where the number appears in the app
-- MAGIC
-- MAGIC The last cell **fails with an error** if any check fails, so in Step 10 a Job running this file stops the
-- MAGIC pipeline before wrong numbers reach the CMO.
-- MAGIC
-- MAGIC **Set the `catalog` box at the top** to your catalog (`marketing_accel`, or `workspace` if `00_config` fell
-- MAGIC back to it). Then *Run all*.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT "marketing_accel";

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA marketing;
SELECT current_catalog() AS catalog, current_schema() AS schema;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## The checks
-- MAGIC Each `SELECT` is one check: name, app page, expected, actual. All values are cast to `STRING` so numbers,
-- MAGIC rates and campaign IDs fit in one result. Rates on both sides use the same rounding (4 decimals).

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW reconcile_results AS
WITH
-- Independent "truth": straight from the cleaned event log
truth AS (
  SELECT COUNT_IF(event_type = 'sent')         AS sent,
         COUNT_IF(event_type = 'delivered')    AS delivered,
         COUNT_IF(event_type = 'bounced')      AS bounced,
         COUNT_IF(event_type = 'opened')       AS opened,
         COUNT_IF(event_type = 'clicked')      AS clicked,
         COUNT_IF(event_type = 'unsubscribed') AS unsubscribed,
         COUNT_IF(event_type = 'spam_report')  AS spam_reports
  FROM silver_events
),
truth_campaign AS (
  SELECT campaign_id,
         COUNT_IF(event_type = 'delivered')                                                       AS delivered,
         ROUND(COUNT_IF(event_type = 'opened')  / COUNT_IF(event_type = 'delivered'), 4)          AS open_rate,
         ROUND(COUNT_IF(event_type = 'clicked') / COUNT_IF(event_type = 'delivered'), 4)          AS click_rate
  FROM silver_events
  GROUP BY campaign_id
),
last_day AS (SELECT MAX(day) AS d FROM gold_daily_engagement),
truth_rolling AS (
  SELECT ROUND(COUNT_IF(event_type = 'opened') / COUNT_IF(event_type = 'delivered'), 4) AS rate
  FROM silver_events, last_day
  WHERE event_day BETWEEN date_sub(last_day.d, 6) AND last_day.d
),
gold_total AS (SELECT * FROM gold_kpi_summary WHERE segment = 'All Segments'),

checks AS (
  -- ── Page 1 · Overview: funnel + KPI tiles ───────────────────────────────────────────
  SELECT 'Funnel: sent'          AS check_name, '1 Overview' AS app_page, CAST(t.sent AS STRING)         AS expected, CAST(g.sent AS STRING)         AS actual FROM truth t, gold_total g
  UNION ALL SELECT 'Funnel: delivered',    '1 Overview', CAST(t.delivered AS STRING),    CAST(g.delivered AS STRING)    FROM truth t, gold_total g
  UNION ALL SELECT 'Funnel: opened',       '1 Overview', CAST(t.opened AS STRING),       CAST(g.opened AS STRING)       FROM truth t, gold_total g
  UNION ALL SELECT 'Funnel: clicked',      '1 Overview', CAST(t.clicked AS STRING),      CAST(g.clicked AS STRING)      FROM truth t, gold_total g
  UNION ALL SELECT 'Bounced',              '1 Overview', CAST(t.bounced AS STRING),      CAST(g.bounced AS STRING)      FROM truth t, gold_total g
  UNION ALL SELECT 'Unsubscribed',         '1 Overview', CAST(t.unsubscribed AS STRING), CAST(g.unsubscribed AS STRING) FROM truth t, gold_total g
  UNION ALL SELECT 'Spam reports',         '1 Overview', CAST(t.spam_reports AS STRING), CAST(g.spam_reports AS STRING) FROM truth t, gold_total g
  UNION ALL SELECT 'Tile: delivery rate',  '1 Overview', CAST(ROUND(t.delivered / t.sent, 4) AS STRING),      CAST(g.delivery_rate AS STRING)      FROM truth t, gold_total g
  UNION ALL SELECT 'Tile: open rate',      '1 Overview', CAST(ROUND(t.opened / t.delivered, 4) AS STRING),    CAST(g.open_rate AS STRING)          FROM truth t, gold_total g
  UNION ALL SELECT 'Tile: click rate',     '1 Overview', CAST(ROUND(t.clicked / t.delivered, 4) AS STRING),   CAST(g.click_rate AS STRING)         FROM truth t, gold_total g
  UNION ALL SELECT 'Tile: click-to-open',  '1 Overview', CAST(ROUND(t.clicked / t.opened, 4) AS STRING),      CAST(g.click_to_open_rate AS STRING) FROM truth t, gold_total g
  UNION ALL SELECT 'Tile: unsubscribe rate','1 Overview', CAST(ROUND(t.unsubscribed / t.delivered, 4) AS STRING), CAST(g.unsubscribe_rate AS STRING) FROM truth t, gold_total g
  UNION ALL SELECT 'Filter: segments add up to total (sent)', '1 Overview',
                   (SELECT CAST(sent AS STRING) FROM gold_total),
                   (SELECT CAST(SUM(sent) AS STRING) FROM gold_kpi_summary WHERE segment <> 'All Segments')
  UNION ALL SELECT 'Filter: segments add up to total (clicked)', '1 Overview',
                   (SELECT CAST(clicked AS STRING) FROM gold_total),
                   (SELECT CAST(SUM(clicked) AS STRING) FROM gold_kpi_summary WHERE segment <> 'All Segments')
  UNION ALL SELECT 'Trend: daily opens add up to total', '1 Overview',
                   (SELECT CAST(opened AS STRING) FROM truth),
                   (SELECT CAST(SUM(opened) AS STRING) FROM gold_daily_engagement WHERE segment = 'All Segments')
  UNION ALL SELECT 'Trend: no missing days in date spine', '1 Overview',
                   (SELECT CAST(DATEDIFF(MAX(event_day), MIN(event_day)) + 1 AS STRING) FROM silver_events),
                   (SELECT CAST(COUNT(DISTINCT day) AS STRING) FROM gold_daily_engagement)
  UNION ALL SELECT 'Trend: 7-day rolling open rate on last day', '1 Overview',
                   (SELECT CAST(rate AS STRING) FROM truth_rolling),
                   (SELECT CAST(rolling_7d_open_rate AS STRING) FROM gold_daily_engagement, last_day
                     WHERE segment = 'All Segments' AND day = last_day.d)

  -- ── Page 2 · Insight: campaign leaderboard ──────────────────────────────────────────
  UNION ALL SELECT 'Leaderboard: number of campaigns', '2 Insight',
                   (SELECT CAST(COUNT(*) AS STRING) FROM silver_campaigns),
                   (SELECT CAST(COUNT(*) AS STRING) FROM gold_campaign_performance)
  UNION ALL SELECT 'Leaderboard: campaigns with wrong open rate', '2 Insight', '0',
                   (SELECT CAST(COUNT(*) AS STRING) FROM gold_campaign_performance g JOIN truth_campaign t USING (campaign_id)
                     WHERE NOT (g.open_rate <=> t.open_rate))
  UNION ALL SELECT 'Leaderboard: campaigns with wrong click rate', '2 Insight', '0',
                   (SELECT CAST(COUNT(*) AS STRING) FROM gold_campaign_performance g JOIN truth_campaign t USING (campaign_id)
                     WHERE NOT (g.click_rate <=> t.click_rate))
  UNION ALL SELECT 'Leaderboard: best campaign (rank 1)', '2 Insight',
                   (SELECT campaign_id FROM truth_campaign WHERE delivered >= 500 ORDER BY click_rate DESC, campaign_id LIMIT 1),
                   (SELECT campaign_id FROM gold_campaign_performance WHERE best_rank = 1)
  UNION ALL SELECT 'Leaderboard: worst campaign (rank 1)', '2 Insight',
                   (SELECT campaign_id FROM truth_campaign WHERE delivered >= 500 ORDER BY click_rate ASC, campaign_id LIMIT 1),
                   (SELECT campaign_id FROM gold_campaign_performance WHERE worst_rank = 1)
  UNION ALL SELECT 'Leaderboard: total cost', '2 Insight',
                   (SELECT CAST(SUM(cost) AS STRING) FROM silver_campaigns),
                   (SELECT CAST(total_cost AS STRING) FROM gold_total)
  UNION ALL SELECT 'Leaderboard: feedback count', '2 Insight',
                   (SELECT CAST(COUNT(*) AS STRING) FROM silver_feedbacks),
                   (SELECT CAST(SUM(feedback_count) AS STRING) FROM gold_campaign_performance)

  -- ── Page 2 · Insight: AI feedback (Step 5) ─────────────────────────────────────────
  UNION ALL SELECT 'Feedback: every comment has an AI label', '2 Insight',
                   (SELECT CAST(COUNT(*) AS STRING) FROM silver_feedbacks),
                   (SELECT CAST(COUNT(*) AS STRING) FROM gold_feedback_insights)
  UNION ALL SELECT 'Feedback: negative counts per campaign add up', '2 Insight',
                   (SELECT CAST(COUNT_IF(is_negative) AS STRING) FROM gold_feedback_insights),
                   (SELECT CAST(SUM(negative_count) AS STRING) FROM gold_campaign_feedback_summary)
  UNION ALL SELECT 'Feedback: theme chart adds up to total', '2 Insight',
                   (SELECT CAST(COUNT(*) AS STRING) FROM gold_feedback_insights),
                   (SELECT CAST(SUM(n) AS STRING) FROM (SELECT theme, COUNT(*) AS n FROM gold_feedback_insights GROUP BY theme))

  -- ── Genie / A-B table ───────────────────────────────────────────────────────────────
  UNION ALL SELECT 'A/B: variants add up to delivered', '4 Ask Your Data',
                   (SELECT CAST(delivered AS STRING) FROM truth),
                   (SELECT CAST(SUM(delivered) AS STRING) FROM gold_ab_test_results WHERE segment = 'All Segments')
)
SELECT check_name, app_page, expected, actual,
       CASE WHEN expected <=> actual THEN 'PASS' ELSE 'FAIL' END AS status
FROM checks;

-- COMMAND ----------

SELECT * FROM reconcile_results ORDER BY app_page, status, check_name;

-- COMMAND ----------

-- The gate: errors out if any check failed (so a Job running this file fails too)
SELECT CASE
         WHEN COUNT_IF(status = 'FAIL') = 0
           THEN concat('✅ ALL ', CAST(COUNT(*) AS STRING), ' CHECKS PASS: the app numbers match the source.')
         ELSE raise_error(concat('❌ ', CAST(COUNT_IF(status = 'FAIL') AS STRING), ' reconciliation check(s) failed. ',
                                 'See the table above.'))
       END AS result
FROM reconcile_results;
