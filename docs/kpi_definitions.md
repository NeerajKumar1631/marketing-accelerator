# KPI definitions (single source of truth)

Every KPI in the app, in `tests/reconcile.sql` and in the Genie instructions uses **exactly** these definitions.
If you change one, change it in all three places. (PDF golden rule 4: *numbers must match*.)

All counts are **distinct contacts** per campaign, so the formulas stay correct on real data where people open an
email several times.

| KPI | Formula | Notes |
|---|---|---|
| **Sent** | distinct (campaign, contact) with a `sent` event | |
| **Delivered** | distinct (campaign, contact) with a `delivered` event | |
| **Delivery rate** | Delivered ÷ Sent | |
| **Bounce rate** | Bounced ÷ Sent | |
| **Open rate** | Opened ÷ Delivered | industry standard uses *delivered* as the base |
| **Click rate (CTR)** | Clicked ÷ Delivered | |
| **Click-to-open rate (CTOR)** | Clicked ÷ Opened | measures how good the content is once opened |
| **Unsubscribe rate** | Unsubscribed ÷ Delivered | negative signal |
| **Spam complaint rate** | Spam reports ÷ Delivered | negative signal; above 0.1% is a deliverability risk |
| **Cost per click (CPC)** | campaign cost ÷ Clicked | stretch: ROI |
| **7-day rolling open rate** | Σ opened over the last 7 days ÷ Σ delivered over the last 7 days | ratio of sums, **not** the average of daily rates |

**Dates:** an event counts on the day it happened (`DATE(event_date)`). Campaign-level KPIs use all events of
the campaign, whatever their date.

**Best / worst campaign:** ranked by click rate, among campaigns with at least 500 delivered emails (so tiny
campaigns can't top the list by luck).

## Where each KPI lives (Gold)

Rates are stored as **fractions 0–1 rounded to 4 decimals** (0.2734 = 27.34%). The app only formats them.

| KPI | Gold table · column | App page |
|---|---|---|
| Sent / Delivered / Opened / Clicked (funnel) | `gold_kpi_summary` · `sent`, `delivered`, `opened`, `clicked` | 1 |
| Delivery, open, click, CTOR, unsubscribe, spam rates (tiles) | `gold_kpi_summary` · `*_rate` | 1 |
| 7-day rolling open rate | `gold_daily_engagement` · `rolling_7d_open_rate` | 1 |
| Campaign rates, cost per click, best/worst | `gold_campaign_performance` · `*_rate`, `cost_per_click`, `best_rank`, `worst_rank`, `performance_tier` | 2 |
| A/B open rate and lift | `gold_ab_test_results` · `open_rate`, `open_rate_lift_vs_a` | 4 (Genie) |

Each row above is checked by `tests/reconcile.sql`.
