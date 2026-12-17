# Curated questions (sample questions + example SQL + benchmarks)

Source of truth: table `genie_curated_questions`, created by `src/07_genie_prep.py`.
Use them three ways in the Genie space:
1. **Sample questions**: the clickable starter questions users see.
2. **SQL queries / example SQL** (Instructions → SQL Queries): question as the title, SQL as the query.
   Genie learns your patterns from these.
3. **Benchmarks** tab: question + the SQL as the "ground truth" answer; run them to score Genie.

Queries use full 3-part names (`marketing_accel.marketing.<table>`): Genie example queries run without a default
catalog/schema, so short names fail with TABLE_OR_VIEW_NOT_FOUND. If your catalog is `workspace`, replace `marketing_accel`.

| # | Question | Demo beat |
|---|---|---|
| 1 | What are our overall open rate, click rate and click-to-open rate? | 1 Funnel overview |
| 2 | Which 5 campaigns have the lowest click rate? | 2 Weakest campaign |
| 3 | Why is our weakest campaign failing? | 3 Negative feedback themes |
| 4 | What do customers complain about most? | 3 |
| 5 | Which segment has the best click-to-open rate? | 1 |
| 6 | Show the 7-day rolling open rate for Lapsed Customers | 1 |
| 7 | Did variant B beat variant A in each segment? | extra |
| 8 | How much more do we pay per click on the Bottom 5 campaigns than on the Top 5? | stretch: ROI |

## 1 · What are our overall open rate, click rate and click-to-open rate?
```sql
SELECT ROUND(100 * open_rate, 1) AS open_rate_pct, ROUND(100 * click_rate, 2) AS click_rate_pct,
       ROUND(100 * click_to_open_rate, 1) AS click_to_open_rate_pct
FROM marketing_accel.marketing.gold_kpi_summary WHERE segment = 'All Segments'
```

## 2 · Which 5 campaigns have the lowest click rate?
```sql
SELECT campaign_id, campaign_name, subject_line, delivered, ROUND(100 * click_rate, 2) AS click_rate_pct
FROM marketing_accel.marketing.gold_campaign_performance WHERE eligible_for_ranking
ORDER BY worst_rank LIMIT 5
```

## 3 · Why is our weakest campaign failing?
```sql
SELECT p.campaign_id, p.campaign_name, p.subject_line, ROUND(100 * p.click_rate, 2) AS click_rate_pct,
       f.negative_count, f.top_negative_theme, f.ai_complaint_summary
FROM marketing_accel.marketing.gold_campaign_performance p
LEFT JOIN marketing_accel.marketing.gold_campaign_feedback_summary f ON f.campaign_id = p.campaign_id
WHERE p.worst_rank = 1
```

## 4 · What do customers complain about most?
```sql
SELECT theme, COUNT(*) AS negative_feedbacks
FROM marketing_accel.marketing.gold_feedback_insights WHERE is_negative
GROUP BY theme ORDER BY negative_feedbacks DESC
```

## 5 · Which segment has the best click-to-open rate?
```sql
SELECT segment, ROUND(100 * click_to_open_rate, 1) AS click_to_open_rate_pct,
       ROUND(100 * click_rate, 2) AS click_rate_pct, delivered
FROM marketing_accel.marketing.gold_kpi_summary WHERE NOT is_total
ORDER BY click_to_open_rate DESC
```

## 6 · Show the 7-day rolling open rate for Lapsed Customers
```sql
SELECT day, ROUND(100 * rolling_7d_open_rate, 1) AS rolling_7d_open_rate_pct
FROM marketing_accel.marketing.gold_daily_engagement WHERE segment = 'Lapsed Customers'
ORDER BY day
```

## 7 · Did variant B beat variant A in each segment?
```sql
SELECT segment, ab_variant, delivered, ROUND(100 * open_rate, 1) AS open_rate_pct,
       ROUND(100 * open_rate_lift_vs_a, 1) AS lift_vs_a_points
FROM marketing_accel.marketing.gold_ab_test_results ORDER BY segment, ab_variant
```

## 8 · How much more do we pay per click on the Bottom 5 campaigns than on the Top 5?
```sql
SELECT performance_tier, SUM(cost) AS total_cost, SUM(clicked) AS clicks,
       ROUND(try_divide(SUM(cost), SUM(clicked)), 2) AS cost_per_click
FROM marketing_accel.marketing.gold_campaign_performance WHERE performance_tier IN ('Top 5', 'Bottom 5')
GROUP BY performance_tier
```
