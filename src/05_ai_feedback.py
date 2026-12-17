# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · AI feedback enrichment: sentiment, themes, and *proving* the AI is right
# MAGIC
# MAGIC **Goal:** let an LLM read all 118 customer comments and label each one with a **sentiment** (positive /
# MAGIC negative / neutral) and a **theme** (why they're happy or angry). Then **measure** how accurate the AI is
# MAGIC against the answer key, check it is equally accurate for every customer group (fairness), and publish
# MAGIC the results as Gold tables for App page 2 ("Insight").
# MAGIC
# MAGIC ```
# MAGIC silver_feedbacks ──► AI (2 methods) ──► silver_feedback_ai          (raw AI output, stored once = cache)
# MAGIC                                    └──► normalise + guardrail ──► evaluate vs answer key ──► gold_ai_eval_metrics
# MAGIC                                                                └──► gold_feedback_insights (best method)
# MAGIC                                                                └──► gold_campaign_feedback_summary (+ AI summary)
# MAGIC ```
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | **AI Functions**: call an LLM from plain SQL | sections 1–2 |
# MAGIC | Task functions (`ai_analyze_sentiment`, `ai_classify`) vs general `ai_query` + a prompt | section 2 |
# MAGIC | **Prompt engineering**: label descriptions, strict output format, temperature 0 | section 3 |
# MAGIC | **Batch inference** + storing results (never call the LLM twice for the same row) | section 3 |
# MAGIC | **Output guardrail**: force free text into an allowed label | section 4 |
# MAGIC | **Evaluation**: accuracy, confusion matrix, choosing a method by evidence | section 5 |
# MAGIC | **Fairness check**: is the AI equally good for every segment? | section 6 |
# MAGIC | **Grounded summarisation** for executives | section 8 |
# MAGIC | **PII redaction** with `ai_mask` (responsible AI) | section 9 |
# MAGIC
# MAGIC Run **cell by cell**. AI cells take 30 s to a few minutes: that's the model working through every row.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import time
from datetime import datetime
from pyspark.sql import functions as F

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")
EP = LLM_ENDPOINT

SENTIMENTS = ["negative", "positive", "neutral"]
THEME_GUIDE = {   # label -> description the LLM sees. Same labels as the answer key.
    "too frequent": "the customer receives too many emails",
    "misleading subject line": "the subject line was clickbait, exaggerated or did not match the email",
    "irrelevant content": "the email was not relevant to the customer or their situation",
    "broken link or technical issue": "links, images, unsubscribe or display did not work",
    "pricing": "complaints about prices, discount value, fees or charges",
    "useful content": "the customer found the content helpful or interesting",
    "good offer": "the customer liked the deal, discount or offer",
    "question or request": "the customer asks a question or asks for a change",
}
THEMES = list(THEME_GUIDE)


def sql_str(text):
    return text.replace("'", "\\'")


def document(table, table_comment, column_comments):
    spark.sql(f"COMMENT ON TABLE {table} IS '{sql_str(table_comment)}'")
    for col, txt in column_comments.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{sql_str(txt)}'")


def try_sql(query):
    """Run SQL; return (rows, None) on success or (None, short error) on failure."""
    try:
        return spark.sql(query).collect(), None
    except Exception as e:
        return None, str(e).splitlines()[0][:300]


print("LLM endpoint:", EP)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Smoke test: can we reach the LLM?
# MAGIC `ai_query(endpoint, prompt)` sends a prompt to a model served by Databricks and returns its answer as a
# MAGIC string, from plain SQL. `modelParameters => named_struct('temperature', 0.0, ...)` makes the model
# MAGIC **deterministic** (temperature 0 = always the most likely answer), which is what we want for labelling.
# MAGIC `max_tokens` caps the answer length (and the cost).

# COMMAND ----------

def params(max_tokens):
    return f", modelParameters => named_struct('temperature', 0.0, 'max_tokens', {max_tokens})" if USE_PARAMS else ""

rows, err = try_sql(f"""SELECT ai_query('{EP}', 'Reply with exactly the word OK',
                        modelParameters => named_struct('temperature', 0.0, 'max_tokens', 5)) AS reply""")
USE_PARAMS = err is None
if not USE_PARAMS:
    rows, err = try_sql(f"SELECT ai_query('{EP}', 'Reply with exactly the word OK') AS reply")
    if err:
        raise RuntimeError(f"Cannot reach {EP}: {err}\n→ Check LLM_ENDPOINT in 00_config (Step 1, Unity Gateway list).")
print("Model replied:", rows[0]["reply"], "| temperature control:", "yes" if USE_PARAMS else "not supported, using defaults")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Two ways to do the same job
# MAGIC | Method | How | Pros | Cons |
# MAGIC |---|---|---|---|
# MAGIC | **Task functions** | `ai_analyze_sentiment(text)`, `ai_classify(text, ARRAY(labels))` | one line, no prompt to write | can't explain what a label means; less control |
# MAGIC | **`ai_query` + prompt** | your own instructions to a model you choose (Llama 3.3 70B) | full control, label descriptions | you must write and test the prompt |
# MAGIC
# MAGIC We'll run **both** and let the answer key decide which is better. That's how professionals pick an AI
# MAGIC approach: with evidence, not opinion. If your workspace doesn't offer the task functions, the notebook
# MAGIC simply uses the prompt method.

# COMMAND ----------

labels_sql = ", ".join(f"'{t}'" for t in THEMES)
rows, err = try_sql(f"""SELECT ai_analyze_sentiment('I love these emails, very helpful') AS s,
                               ai_classify('The link in your email is broken', ARRAY({labels_sql})) AS c""")
BUILTIN_OK = err is None
print("Task functions available:", BUILTIN_OK, "" if BUILTIN_OK else f"({err})")
if BUILTIN_OK:
    print("  sample →", rows[0]["s"], "|", rows[0]["c"])

# Try both on 5 rows before spending calls on all 118 (always test small first)
builtin_cols = (f"ai_analyze_sentiment(feedback_text) AS builtin_sentiment, "
                f"ai_classify(feedback_text, ARRAY({labels_sql})) AS builtin_theme, ") if BUILTIN_OK else ""
display(spark.sql(f"SELECT feedback_text, {builtin_cols} '(prompt method in next cell)' AS note FROM silver_feedbacks LIMIT 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Prompt engineering + batch inference
# MAGIC Good prompts for classification:
# MAGIC 1. **Role + task** ("You label customer feedback about marketing emails").
# MAGIC 2. **The exact allowed answers**, each with a short **description** (the model can't read our minds).
# MAGIC 3. **Strict output format** ("Reply with the label only, lower case, nothing else").
# MAGIC 4. **Temperature 0**.
# MAGIC
# MAGIC **Batch inference:** we run the AI over *all* rows in one `CREATE TABLE ... AS SELECT`. Databricks sends
# MAGIC the rows to the model in parallel. The answers are **stored** in `silver_feedback_ai`. The app and every later
# MAGIC query read this table: we never pay for the same AI call twice, and the numbers stay stable between runs
# MAGIC (an LLM might answer slightly differently tomorrow).

# COMMAND ----------

SENT_PROMPT = ("You label customer feedback about marketing emails. "
               "Reply with exactly one word: positive, negative or neutral. No explanation.\\n\\nFeedback: ")
THEME_PROMPT = ("You label customer feedback about marketing emails. Choose exactly one theme from this list:\\n"
                + "\\n".join(f"- {label}: {desc}" for label, desc in THEME_GUIDE.items())
                + "\\nReply with the theme name only, in lower case, nothing else.\\n\\nFeedback: ")

builtin_sql = (f"ai_analyze_sentiment(feedback_text) AS builtin_sentiment_raw, "
               f"ai_classify(feedback_text, ARRAY({labels_sql})) AS builtin_theme_raw,"
               if BUILTIN_OK else
               "CAST(NULL AS STRING) AS builtin_sentiment_raw, CAST(NULL AS STRING) AS builtin_theme_raw,")

t0 = time.time()
spark.sql(f"""
CREATE OR REPLACE TABLE silver_feedback_ai AS
SELECT feedback_id, campaign_id, contact_id, source, created_day, feedback_text,
       {builtin_sql}
       ai_query('{EP}', CONCAT('{SENT_PROMPT}', feedback_text){params(5)})  AS llm_sentiment_raw,
       ai_query('{EP}', CONCAT('{THEME_PROMPT}', feedback_text){params(15)}) AS llm_theme_raw,
       '{EP}'              AS llm_endpoint,
       current_timestamp() AS _enriched_at
FROM silver_feedbacks
""")
print(f"✅ AI labelled {spark.table('silver_feedback_ai').count()} feedbacks in {time.time() - t0:.0f} s")

document(f"{WORK}.silver_feedback_ai",
    "Raw AI output for every feedback, stored once so the LLM is never called twice for the same row. "
    "*_raw columns are exactly what the model returned, before guardrails.",
    {"builtin_sentiment_raw": "Output of ai_analyze_sentiment (NULL if task functions unavailable).",
     "builtin_theme_raw": "Output of ai_classify with the 8 theme labels.",
     "llm_sentiment_raw": "Output of ai_query with the sentiment prompt.",
     "llm_theme_raw": "Output of ai_query with the theme prompt (labels + descriptions).",
     "llm_endpoint": "Model serving endpoint used for ai_query."})

display(spark.sql("SELECT feedback_text, builtin_sentiment_raw, llm_sentiment_raw, builtin_theme_raw, llm_theme_raw "
                  "FROM silver_feedback_ai LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Output guardrail: only allowed labels get through
# MAGIC An LLM returns *free text*. It might say `Pricing.`, `"pricing"` or `Theme: pricing`. Downstream code needs
# MAGIC exactly one of our 8 labels. The guardrail: lower-case the answer, look for an allowed label inside it, and
# MAGIC if none is found, label it **`unclassified`** (visible and countable, never silently wrong).
# MAGIC `ai_analyze_sentiment` can also return `mixed`; our scale has 3 classes, so `mixed` becomes `neutral`.

# COMMAND ----------

def guardrail(col, labels, extra=""):
    whens = " ".join(f"WHEN contains(lower({col}), '{l}') THEN '{l}'" for l in labels)
    return f"CASE WHEN {col} IS NULL THEN NULL {whens} {extra} ELSE 'unclassified' END"

MIXED = "WHEN contains(lower({c}), 'mixed') THEN 'neutral'"
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW feedback_ai_clean AS
SELECT feedback_id, campaign_id, contact_id, source, created_day, feedback_text, llm_endpoint,
       {guardrail('builtin_sentiment_raw', SENTIMENTS, MIXED.format(c='builtin_sentiment_raw'))} AS builtin_sentiment,
       {guardrail('builtin_theme_raw', THEMES)}                                                 AS builtin_theme,
       {guardrail('llm_sentiment_raw', SENTIMENTS, MIXED.format(c='llm_sentiment_raw'))}         AS llm_sentiment,
       {guardrail('llm_theme_raw', THEMES)}                                                     AS llm_theme
FROM silver_feedback_ai
""")
display(spark.sql("""
  SELECT 'llm_theme' AS col, llm_theme AS label, COUNT(*) AS n FROM feedback_ai_clean GROUP BY ALL
  UNION ALL
  SELECT 'llm_sentiment', llm_sentiment, COUNT(*) FROM feedback_ai_clean GROUP BY ALL
  ORDER BY col, n DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Evaluation: how often is the AI right?
# MAGIC The **answer key** (`source.raw_feedbacks_labels`) was created together with the data in Step 1. We join it
# MAGIC here **only** to measure accuracy. It never goes into a table the app reads.
# MAGIC
# MAGIC * **Accuracy** = correct labels ÷ all labels.
# MAGIC * The best method per task (highest accuracy; on a tie, the cheaper task function) is used for the Gold tables.
# MAGIC * Every run is **appended** to `gold_ai_eval_metrics`, so you can see whether a new model or prompt made
# MAGIC   things better or worse over time. That's the core idea of **MLOps / LLMOps**.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW feedback_eval AS
SELECT c.*, l.true_sentiment, l.true_theme, ct.segment
FROM feedback_ai_clean c
JOIN {SRC}.raw_feedbacks_labels l USING (feedback_id)
JOIN silver_contacts ct USING (contact_id)
""")

METHODS = [  # (task, column, method description)
    ("sentiment", "builtin_sentiment", "ai_analyze_sentiment"),
    ("sentiment", "llm_sentiment", f"ai_query prompt ({EP})"),
    ("theme", "builtin_theme", "ai_classify"),
    ("theme", "llm_theme", f"ai_query prompt with label descriptions ({EP})"),
]
results = []
for task, col, method in METHODS:
    r = spark.sql(f"""SELECT COUNT(*) AS n, COUNT_IF({col} = true_{task}) AS correct,
                             COUNT_IF({col} = 'unclassified') AS unclassified
                      FROM feedback_eval WHERE {col} IS NOT NULL""").first()
    if r["n"]:
        results.append(dict(task=task, column=col, method=method, n=r["n"], correct=r["correct"],
                            unclassified=r["unclassified"], accuracy=round(r["correct"] / r["n"], 4)))

CHOSEN = {}
for task in ["sentiment", "theme"]:
    best = max((x for x in results if x["task"] == task), key=lambda x: (x["accuracy"], x["column"].startswith("builtin")))
    CHOSEN[task] = best
for x in results:
    x["chosen"] = CHOSEN[x["task"]] is x
    print(f"{x['task']:<9} {x['method'][:55]:<55} accuracy {100 * x['accuracy']:5.1f}%  "
          f"({x['correct']}/{x['n']}, unclassified {x['unclassified']}) {'← chosen' if x['chosen'] else ''}")

run_ts = datetime.now()
metrics = spark.createDataFrame(
    [(run_ts, x["task"], x["method"], EP, x["n"], x["correct"], x["unclassified"], x["accuracy"], x["chosen"])
     for x in results],
    "run_ts TIMESTAMP, task STRING, method STRING, model_endpoint STRING, n LONG, correct LONG, "
    "unclassified LONG, accuracy DOUBLE, chosen BOOLEAN")
metrics.write.mode("append").saveAsTable(f"{WORK}.gold_ai_eval_metrics")
document(f"{WORK}.gold_ai_eval_metrics",
    "History of AI accuracy runs: one row per run, task and method, measured against the answer key.",
    {"run_ts": "When the evaluation ran.", "task": "sentiment or theme.", "method": "AI method evaluated.",
     "model_endpoint": "LLM endpoint configured for the run.", "n": "Feedbacks evaluated.",
     "correct": "Feedbacks where the AI label matched the answer key.",
     "unclassified": "Answers the guardrail could not map to an allowed label.",
     "accuracy": "correct / n, fraction 0-1.", "chosen": "True if this method fed the Gold tables in this run."})

# COMMAND ----------

# MAGIC %md
# MAGIC ### Confusion matrix: *where* does the AI go wrong?
# MAGIC Rows = true theme, columns = what the AI said. Everything on the diagonal is correct. Make it a chart:
# MAGIC **+ → Visualization → Heatmap**, X = `predicted`, Y = `true_theme`, colour = `n`.
# MAGIC Typical confusions are themes that really do overlap (e.g. *pricing* vs *good offer*), which tells you
# MAGIC which label descriptions to sharpen.

# COMMAND ----------

THEME_COL, SENT_COL = CHOSEN["theme"]["column"], CHOSEN["sentiment"]["column"]
display(spark.sql(f"""
  SELECT true_theme, {THEME_COL} AS predicted, COUNT(*) AS n
  FROM feedback_eval GROUP BY ALL ORDER BY true_theme, n DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Fairness check: is the AI equally accurate for every group?
# MAGIC If the AI were much worse at reading feedback from, say, *Students*, their complaints would be under-counted
# MAGIC and the CMO would make decisions that ignore them. We compare each segment's accuracy with the overall
# MAGIC accuracy and flag gaps over 15 points.
# MAGIC
# MAGIC ⚠️ With ~20 comments per segment, one mistake moves accuracy by 5 points, so treat a flag as "look closer",
# MAGIC not as proof of bias. On real data you'd want hundreds of labelled examples per group.

# COMMAND ----------

fair = spark.sql(f"""
  WITH by_seg AS (
    SELECT segment, COUNT(*) AS n,
           ROUND(AVG(CAST({THEME_COL} = true_theme AS INT)), 4)     AS theme_accuracy,
           ROUND(AVG(CAST({SENT_COL} = true_sentiment AS INT)), 4)  AS sentiment_accuracy
    FROM feedback_eval GROUP BY segment
  ),
  overall AS (
    SELECT AVG(CAST({THEME_COL} = true_theme AS INT)) AS t, AVG(CAST({SENT_COL} = true_sentiment AS INT)) AS s
    FROM feedback_eval
  )
  SELECT b.*,
         ROUND(b.theme_accuracy - o.t, 4)     AS theme_gap_vs_overall,
         ROUND(b.sentiment_accuracy - o.s, 4) AS sentiment_gap_vs_overall,
         (b.theme_accuracy < o.t - 0.15 OR b.sentiment_accuracy < o.s - 0.15) AS flag_for_review
  FROM by_seg b CROSS JOIN overall o
  ORDER BY b.theme_accuracy""")
display(fair)
flagged = [r["segment"] for r in fair.collect() if r["flag_for_review"]]
print("⚠️ Review these segments:" if flagged else "✅ No segment is more than 15 points below overall accuracy.",
      ", ".join(flagged))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · `gold_feedback_insights`: one row per feedback (App page 2)
# MAGIC Built from the **chosen** method. Note what is *not* here: the true labels. The app shows what the AI
# MAGIC concluded, exactly as it would on new, unlabelled feedback.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE gold_feedback_insights AS
SELECT f.feedback_id, f.campaign_id, c.campaign_name, ct.segment, f.source, f.created_day, f.feedback_text,
       f.{SENT_COL}                    AS sentiment,
       f.{THEME_COL}                   AS theme,
       f.{SENT_COL} = 'negative'       AS is_negative,
       '{sql_str(CHOSEN["sentiment"]["method"])}' AS sentiment_method,
       '{sql_str(CHOSEN["theme"]["method"])}'     AS theme_method,
       current_timestamp()             AS _processed_at
FROM feedback_ai_clean f
JOIN silver_campaigns c USING (campaign_id)
JOIN silver_contacts ct USING (contact_id)
""")
document(f"{WORK}.gold_feedback_insights",
    "Customer feedback with AI-assigned sentiment and theme, one row per feedback. Used by the Insight page.",
    {"feedback_id": "Feedback key.", "campaign_id": "Campaign the feedback is about.",
     "campaign_name": "Campaign display name.", "segment": "Segment of the contact who wrote it.",
     "source": "email reply, survey or web form.", "created_day": "Date the feedback was written.",
     "feedback_text": "Cleaned feedback text.",
     "sentiment": "AI sentiment: positive, negative, neutral (or unclassified).",
     "theme": "AI theme: too frequent, misleading subject line, irrelevant content, broken link or technical "
              "issue, pricing, useful content, good offer, question or request (or unclassified).",
     "is_negative": "True when sentiment = negative.",
     "sentiment_method": "AI method that produced the sentiment.",
     "theme_method": "AI method that produced the theme."})

display(spark.sql("""
  SELECT theme, COUNT(*) AS feedbacks, COUNT_IF(is_negative) AS negative
  FROM gold_feedback_insights GROUP BY theme ORDER BY negative DESC, feedbacks DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · `gold_campaign_feedback_summary`: one sentence per problem campaign
# MAGIC For each campaign with **3 or more negative comments**, the LLM writes a one-sentence summary for the CMO.
# MAGIC This is **grounded** generation: the prompt contains the actual comments and forbids inventing facts, so
# MAGIC the summary can be checked against the source texts. We also join the campaign's click rate and tier, so
# MAGIC the CMO sees *"worst performer"* and *"why customers are unhappy"* in one row.

# COMMAND ----------

SUMMARY_PROMPT = ("You write for a Chief Marketing Officer. In one sentence of at most 25 words, summarise what "
                  "these customers complain about in this email campaign. Use only the feedback below. "
                  "Do not invent numbers or facts.\\n\\nFeedback: ")
spark.sql(f"""
CREATE OR REPLACE TABLE gold_campaign_feedback_summary AS
WITH per_campaign AS (
  SELECT campaign_id, campaign_name,
         COUNT(*)                                          AS feedback_count,
         COUNT_IF(is_negative)                             AS negative_count,
         ROUND(COUNT_IF(is_negative) / COUNT(*), 4)        AS negative_share,
         CONCAT_WS(' | ', COLLECT_LIST(CASE WHEN is_negative THEN feedback_text END)) AS negative_texts
  FROM gold_feedback_insights
  GROUP BY campaign_id, campaign_name
),
top_theme AS (
  SELECT campaign_id, theme,
         ROW_NUMBER() OVER (PARTITION BY campaign_id ORDER BY COUNT(*) DESC, theme) AS rn
  FROM gold_feedback_insights WHERE is_negative
  GROUP BY campaign_id, theme
),
summaries AS (
  SELECT campaign_id,
         ai_query('{EP}', CONCAT('{SUMMARY_PROMPT}', negative_texts){params(60)}) AS ai_complaint_summary
  FROM per_campaign WHERE negative_count >= 3
)
SELECT p.campaign_id, p.campaign_name, p.feedback_count, p.negative_count, p.negative_share,
       t.theme AS top_negative_theme, s.ai_complaint_summary,
       g.click_rate, g.performance_tier,
       current_timestamp() AS _processed_at
FROM per_campaign p
LEFT JOIN top_theme t ON t.campaign_id = p.campaign_id AND t.rn = 1
LEFT JOIN summaries s ON s.campaign_id = p.campaign_id
JOIN gold_campaign_performance g ON g.campaign_id = p.campaign_id
""")
document(f"{WORK}.gold_campaign_feedback_summary",
    "Feedback per campaign: counts, share negative, most common negative theme and an AI one-sentence complaint "
    "summary (only for campaigns with 3+ negative comments). Joined with click rate and performance tier.",
    {"feedback_count": "Number of feedback messages.", "negative_count": "Number with negative sentiment.",
     "negative_share": "negative_count / feedback_count, fraction 0-1.",
     "top_negative_theme": "Most frequent theme among negative feedback.",
     "ai_complaint_summary": "LLM summary of the negative feedback, grounded in the texts. NULL if < 3 negatives.",
     "click_rate": "Campaign click rate (from gold_campaign_performance).",
     "performance_tier": "Top 5, Bottom 5, Middle or Too small to rank."})

display(spark.sql("""
  SELECT campaign_id, campaign_name, performance_tier, ROUND(100 * click_rate, 2) AS ctr_pct,
         negative_count, top_negative_theme, ai_complaint_summary
  FROM gold_campaign_feedback_summary
  WHERE ai_complaint_summary IS NOT NULL
  ORDER BY negative_count DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Responsible AI: redact PII before text leaves your control
# MAGIC Our feedback contains no personal data, but real feedback often does ("Hi, I'm Jane, call me on 555-0101").
# MAGIC `ai_mask(text, ARRAY(...))` replaces the listed kinds of personal data with `[MASKED]`. In production you'd
# MAGIC run it **before** storing or sending text to any model.

# COMMAND ----------

rows, err = try_sql("""SELECT ai_mask('Hi, I am Jane Doe, email jane.doe@example.com or call 555-0101 about my order.',
                                      ARRAY('person', 'email', 'phone')) AS masked""")
print("Masked:", rows[0]["masked"] if rows else f"ai_mask not available here ({err})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 · ✅ Checks

# COMMAND ----------

n_fb, n_gold = spark.table("silver_feedbacks").count(), spark.table("gold_feedback_insights").count()
assert n_gold == n_fb, f"gold_feedback_insights has {n_gold} rows, expected {n_fb}"

unclassified = spark.sql("SELECT COUNT_IF(theme = 'unclassified' OR sentiment = 'unclassified') AS u "
                         "FROM gold_feedback_insights").first()["u"]
bottom = spark.sql("""SELECT campaign_id, negative_share, ai_complaint_summary IS NOT NULL AS has_summary
                      FROM gold_campaign_feedback_summary WHERE performance_tier = 'Bottom 5'""").collect()

print(f"Sentiment accuracy: {100 * CHOSEN['sentiment']['accuracy']:.1f}% ({CHOSEN['sentiment']['method']})")
print(f"Theme accuracy:     {100 * CHOSEN['theme']['accuracy']:.1f}% ({CHOSEN['theme']['method']})")
print(f"Unclassified labels: {unclassified} of {n_gold}")
for r in sorted(bottom, key=lambda r: r["campaign_id"]):
    print(f"  {r['campaign_id']}: {100 * r['negative_share']:.0f}% negative, AI summary: {r['has_summary']}")

if CHOSEN["sentiment"]["accuracy"] < 0.8 or CHOSEN["theme"]["accuracy"] < 0.7:
    print("⚠️ Accuracy is lower than expected: look at the confusion matrix and tell me the numbers.")
print("✅ Step 5 complete: feedback is AI-labelled, evaluated and published to Gold.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your notes (double-click to edit)
# MAGIC * Sentiment accuracy: task function …% vs prompt …% → chosen: …
# MAGIC * Theme accuracy: task function …% vs prompt …% → chosen: …
# MAGIC * Most common confusion in the matrix: true … predicted as …
# MAGIC * Fairness: lowest-accuracy segment … (…%), flagged? …
# MAGIC * Top negative themes: …
# MAGIC * AI summary for CMP-0042: "…"
