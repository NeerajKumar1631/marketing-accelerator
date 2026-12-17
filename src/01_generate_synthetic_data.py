# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate the synthetic marketing data
# MAGIC
# MAGIC The assignment expects five source tables (`events`, `campaigns`, `raw_feedbacks`, `raw_issues`, `contacts`).
# MAGIC You don't have them, so this notebook **creates realistic fake data with the same columns** and saves it as
# MAGIC Delta tables in `<catalog>.source`. Everything is fictional (golden rule 5: synthetic data, no client names).
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | `%run` to share config between notebooks | cell 2 |
# MAGIC | **PySpark DataFrame**: a distributed table you transform with code, evaluated **lazily** | contacts, sends |
# MAGIC | `spark.range`, `withColumn`, `when/otherwise`, `join`, `where`, `unionByName` | throughout |
# MAGIC | **Deterministic pseudo-randomness** with `xxhash64` (same data every run, on any cluster) | `prand()` |
# MAGIC | **MAP column** (semi-structured key → value data) with `create_map` | events.metadata |
# MAGIC | Building small tables in plain Python, then `spark.createDataFrame` with a schema | campaigns, feedback |
# MAGIC | Writing **Delta tables** to Unity Catalog with `saveAsTable` + `COMMENT ON TABLE` | save cells |
# MAGIC | Data quality checks with `assert` | last cells |
# MAGIC
# MAGIC ### The story baked into the data
# MAGIC * 100 email campaigns over Sep–Nov 2026, each sent to one audience **segment**.
# MAGIC * Most campaigns are average, **5 are stars**, and **5 are clearly weak** (spammy subject lines, low opens,
# MAGIC   more unsubscribes). Campaign **CMP-0042 "Flash Sale – Last Chance"** is the demo's villain.
# MAGIC * Customer feedback on weak campaigns is mostly negative, with recognisable themes, so the AI in Step 5 has
# MAGIC   something real to find.
# MAGIC * A/B variant **B** opens ~10% better than **A**: a hidden pattern for a later experiment-analysis extension.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Helpers
# MAGIC `F.rand(seed)` looks reproducible, but its output depends on how Spark splits data into partitions, which can
# MAGIC change between runs on serverless compute. Hashing the row's own keys is **fully deterministic**: the same
# MAGIC (campaign, contact, salt) always gives the same number between 0 and 1. The *salt* lets one row draw many
# MAGIC independent "dice rolls" (open? click? unsubscribe?).

# COMMAND ----------

import random
import datetime as dt
from functools import reduce
from pyspark.sql import DataFrame, functions as F

N_CONTACTS = 20_000
SEGMENTS = ["New Subscribers", "Loyal Customers", "Lapsed Customers", "Enterprise Leads", "SMB Leads", "Students"]
DATA_END = dt.date(2026, 11, 30)


def prand(*cols, salt: str):
    """Deterministic pseudo-random number in [0, 1) computed from column values + a salt string."""
    return F.pmod(F.xxhash64(*[F.col(c) for c in cols], F.lit(salt)), F.lit(1_000_000)) / F.lit(1_000_000.0)


def pick(u, options, weights):
    """Turn a uniform number u in [0,1) into one of `options`, with the given relative weights."""
    total, cum, expr = float(sum(weights)), 0.0, None
    for opt, w in zip(options[:-1], weights[:-1]):
        cum += w / total
        expr = F.when(u < cum, F.lit(opt)) if expr is None else expr.when(u < cum, F.lit(opt))
    return expr.otherwise(F.lit(options[-1]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Contacts (20,000 people)
# MAGIC `spark.range(1, N+1)` makes a one-column DataFrame `id = 1..N`. Each `withColumn` adds a column computed from
# MAGIC others. Nothing actually runs yet: Spark only builds a **plan** (lazy evaluation). Work happens when an
# MAGIC *action* such as `display`, `count` or `saveAsTable` needs the result.
# MAGIC
# MAGIC Emails use `example.com`, a domain reserved for documentation, so no real person can ever receive them.

# COMMAND ----------

FIRST_NAMES = ["Avery", "Jordan", "Riley", "Casey", "Morgan", "Taylor", "Quinn", "Rowan", "Skyler", "Emerson",
               "Harper", "Kai", "Logan", "Parker", "Reese", "Sage", "Drew", "Elliot", "Finley", "Hayden",
               "Jamie", "Kendall", "Lane", "Micah", "Noel", "Peyton", "Remy", "Sasha", "Tatum", "Wren"]

contacts = (
    spark.range(1, N_CONTACTS + 1)
    .withColumn("contact_id", F.format_string("C%05d", F.col("id")))
    # contact id mod 6 decides the segment: equal-sized segments, and easy to reproduce in plain Python later
    .withColumn("segment", F.element_at(F.array(*[F.lit(s) for s in SEGMENTS]), (F.col("id") % 6 + 1).cast("int")))
    .withColumn("first_name", F.element_at(F.array(*[F.lit(n) for n in FIRST_NAMES]),
                                           (F.pmod(F.xxhash64("id", F.lit("fn")), F.lit(len(FIRST_NAMES))) + 1).cast("int")))
    .withColumn("email", F.concat(F.lit("user"), F.lpad(F.col("id").cast("string"), 5, "0"), F.lit("@example.com")))
    .withColumn("country", pick(prand("id", salt="country"),
                                ["United States", "United Kingdom", "India", "Germany", "Canada", "Australia", "France", "Netherlands"],
                                [34, 14, 14, 10, 9, 7, 6, 6]))
    .withColumn("industry", pick(prand("id", salt="industry"),
                                 ["Retail", "Technology", "Healthcare", "Finance", "Education", "Manufacturing", "Hospitality"],
                                 [22, 20, 13, 13, 12, 11, 9]))
    .withColumn("job_level", F.when(F.col("segment") == "Students", F.lit("Student"))
                .otherwise(pick(prand("id", salt="job"),
                                ["Individual Contributor", "Manager", "Director", "VP", "C-Level"], [45, 28, 15, 8, 4])))
    # New subscribers joined in the last 60 days; everyone else in the last 3 years
    .withColumn("signup_date", F.date_sub(F.lit(DATA_END),
                F.when(F.col("segment") == "New Subscribers", (prand("id", salt="signup") * 60).cast("int"))
                 .otherwise((prand("id", salt="signup") * 1095).cast("int") + 60)))
    .withColumn("opted_in", F.lit(True))
)

display(contacts.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Campaigns (100)
# MAGIC Small reference tables are easiest to build in plain Python and then hand to Spark with
# MAGIC `spark.createDataFrame(rows, schema)`. Passing a schema string fixes each column's type (DATE, DOUBLE…)
# MAGIC instead of letting Spark guess.
# MAGIC
# MAGIC We keep two DataFrames:
# MAGIC * `campaigns`: what gets saved (what a marketer would see in their email tool)
# MAGIC * `campaign_params`: hidden "true" behaviour rates used only to simulate events, **never saved**.

# COMMAND ----------

rng = random.Random(SEED)

TOPICS = [
    ("Autumn Collection Launch", "Introduce the new autumn product line with lookbook imagery.", "Meet the new autumn collection"),
    ("Loyalty Points Reminder", "Remind members of unused loyalty points before they expire.", "Your points are waiting for you"),
    ("Product Webinar Invite", "Invite contacts to a live product walkthrough webinar.", "Join our live product walkthrough"),
    ("Customer Story Spotlight", "Share a customer success story and key results.", "How one team cut costs by 30%"),
    ("Weekend Sale", "Promote a 48-hour weekend discount on selected items.", "48 hours only: weekend savings"),
    ("Onboarding Tips", "Help new subscribers get value in their first weeks.", "3 tips to get started"),
    ("Win-back Offer", "Re-engage lapsed customers with a personalised offer.", "We miss you: here is 15% off"),
    ("Monthly Newsletter", "Monthly roundup of articles, product news and events.", "Your monthly roundup is here"),
    ("New Feature Announcement", "Announce a newly released product feature.", "New: smarter planning tools"),
    ("Student Discount", "Promote the verified student discount programme.", "Students save 20% this term"),
    ("Holiday Gift Guide", "Curated gift ideas for the holiday season.", "Gift ideas they will love"),
    ("Event Invitation", "Invite contacts to a regional in-person event.", "You are invited: city meetup"),
    ("Survey Request", "Ask customers for feedback in a 2-minute survey.", "2 minutes to help us improve"),
    ("Upgrade Offer", "Encourage existing customers to upgrade their plan.", "Unlock more with an upgrade"),
    ("Black Friday Early Access", "Give loyal customers early access to Black Friday deals.", "Early access starts now"),
    ("Case Study Download", "Offer a downloadable industry case study.", "Free case study: retail results"),
    ("Abandoned Cart Nudge", "Remind customers about items left in their cart.", "Still thinking it over?"),
    ("Partner Promotion", "Co-marketing promotion with a partner brand.", "An exclusive partner offer"),
    ("Year in Review", "Personalised summary of the customer year with the brand.", "Your year with us"),
    ("Referral Programme", "Invite customers to refer friends for a reward.", "Give 10, get 10"),
]

WEAK = {   # campaign number -> (topic, description, spammy subject line)
    7:  ("Mega Clearance", "Aggressive clearance push to the whole segment.", "FINAL HOURS!!! EVERYTHING MUST GO"),
    23: ("Daily Deal Blast", "Daily deal email, sent every day of the week.", "Deal of the day (again!)"),
    42: ("Flash Sale – Last Chance", "Urgent flash sale with countdown timer.", "LAST CHANCE!!! 70% OFF EVERYTHING – ENDS TONIGHT"),
    58: ("Guaranteed Savings Event", "Savings event promising guaranteed lowest prices.", "Guaranteed lowest price or your money back!!!"),
    81: ("Act Now Renewal", "Pressure-based renewal reminder.", "ACT NOW or lose your account benefits"),
}
STARS = {12, 35, 64, 77, 95}

camp_rows, param_rows, used_names = [], [], set()
for i in range(1, 101):
    topic, desc, subject = WEAK.get(i, TOPICS[(i - 1) % len(TOPICS)])
    seg = SEGMENTS[rng.randrange(len(SEGMENTS))]
    start = dt.date(2026, 9, 1) + dt.timedelta(days=min(83, int((i - 1) * 83 / 99) + rng.randint(0, 1)))
    end = start + dt.timedelta(days=7)
    name = f"{topic} – {start:%b %d}"
    while name in used_names:
        name += " (2)"
    used_names.add(name)
    audience = rng.randint(680, 1200)
    cost = round(300 + audience * rng.uniform(0.6, 1.6), 2)

    if i in WEAK:
        rates = dict(deliver=rng.uniform(.84, .88), open=rng.uniform(.05, .08), ctr=rng.uniform(.02, .04),
                     unsub=rng.uniform(.025, .04), spam=rng.uniform(.006, .012))
    elif i in STARS:
        rates = dict(deliver=rng.uniform(.97, .99), open=rng.uniform(.42, .50), ctr=rng.uniform(.22, .30),
                     unsub=rng.uniform(.001, .003), spam=rng.uniform(.0002, .0006))
    else:
        rates = dict(deliver=rng.uniform(.92, .98), open=rng.uniform(.16, .36), ctr=rng.uniform(.07, .20),
                     unsub=rng.uniform(.003, .012), spam=rng.uniform(.0005, .002))

    cid = f"CMP-{i:04d}"
    camp_rows.append((cid, name, desc, subject, "email", seg, audience, cost, start, end))
    param_rows.append((cid, seg, start, audience / (N_CONTACTS / len(SEGMENTS)),
                       rates["deliver"], rates["open"], rates["ctr"], rates["unsub"], rates["spam"]))

campaigns = spark.createDataFrame(camp_rows,
    "campaign_id STRING, name STRING, description STRING, subject_line STRING, channel STRING, "
    "target_segment STRING, planned_audience INT, cost DOUBLE, start_date DATE, end_date DATE")

campaign_params = spark.createDataFrame(param_rows,
    "campaign_id STRING, target_segment STRING, start_date DATE, send_prob DOUBLE, "
    "deliver_rate DOUBLE, open_rate DOUBLE, ctr DOUBLE, unsub_rate DOUBLE, spam_rate DOUBLE")

display(campaigns.orderBy("campaign_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Simulate who received each campaign, and what they did
# MAGIC 1. **Join** each campaign to the contacts in its target segment (~3,333 people).
# MAGIC 2. Keep a random share of them (`send_prob`) → about `planned_audience` sends.
# MAGIC 3. Roll the dice for each step of the funnel. Each step can only happen if the previous one did, so
# MAGIC    **sent ≥ delivered ≥ opened ≥ clicked** always holds. Variant **B** gets a 10% open-rate boost.
# MAGIC 4. Give each step a realistic timestamp (opens can arrive up to 3 days later, clicks within 30 minutes of an open).

# COMMAND ----------

def u(salt):
    return prand("campaign_id", "contact_id", salt=salt)

sends = (
    campaign_params
    .join(contacts.select("contact_id", "segment", "country"), F.col("target_segment") == F.col("segment"))
    .where(u("send") < F.col("send_prob"))
    .withColumn("ab_variant", F.when(u("ab") < 0.5, F.lit("A")).otherwise(F.lit("B")))
    .withColumn("is_delivered", u("deliver") < F.col("deliver_rate"))
    .withColumn("is_opened", F.col("is_delivered") &
                (u("open") < F.col("open_rate") * F.when(F.col("ab_variant") == "B", 1.10).otherwise(1.0)))
    .withColumn("is_clicked", F.col("is_opened") & (u("click") < F.col("ctr")))
    .withColumn("is_unsub", F.col("is_delivered") & (u("unsub") < F.col("unsub_rate")))
    .withColumn("is_spam", F.col("is_delivered") & (u("spam") < F.col("spam_rate")))
    # descriptive attributes that end up inside the metadata MAP
    .withColumn("device", pick(u("device"), ["mobile", "desktop", "tablet"], [55, 35, 10]))
    .withColumn("email_client", pick(u("client"), ["Gmail", "Apple Mail", "Outlook", "Other"], [45, 30, 20, 5]))
    .withColumn("link_id", pick(u("link"), ["cta_main", "product_1", "product_2", "footer_blog"], [60, 18, 14, 8]))
    .withColumn("bounce_type", pick(u("btype"), ["soft", "hard"], [70, 30]))
    .withColumn("unsub_reason", pick(u("ureason"), ["too_frequent", "not_relevant", "never_signed_up", "other"], [40, 35, 10, 15]))
    # timestamps as seconds since 1970, converted to TIMESTAMP when the events are built
    .withColumn("t_sent", F.unix_timestamp(F.col("start_date").cast("timestamp"))
                + (u("sday") * 2).cast("int") * 86400 + (8 + (u("shour") * 10).cast("int")) * 3600 + (u("smin") * 3600).cast("int"))
    .withColumn("t_bounced", F.col("t_sent") + 60 + (u("blag") * 600).cast("int"))
    .withColumn("t_delivered", F.col("t_sent") + 30 + (u("dlag") * 270).cast("int"))
    .withColumn("t_opened", F.col("t_delivered") + (F.pow(u("olag"), 2) * 72 * 3600).cast("int"))
    .withColumn("t_clicked", F.col("t_opened") + 5 + (u("clag") * 1800).cast("int"))
    .withColumn("t_unsub", F.col("t_delivered") + 600 + (u("ulag") * 48 * 3600).cast("int"))
    .withColumn("t_spam", F.col("t_delivered") + 300 + (u("splag") * 24 * 3600).cast("int"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Turn the funnel into an event log with a MAP column
# MAGIC Real email platforms send **one row per event**, and put extra details in a flexible key→value field because
# MAGIC every event type has different details. A **MAP<STRING,STRING>** stores exactly that:
# MAGIC `{"device": "mobile", "email_client": "Gmail"}` for an open, `{"bounce_type": "hard"}` for a bounce.
# MAGIC Later you'll read a key with `metadata['device']` and list keys with `map_keys(metadata)`.
# MAGIC
# MAGIC `event_id` is a hash of (campaign, contact, event type): unique and identical on every run.

# COMMAND ----------

def build_events(event_type, condition, ts_col, meta):
    meta_map = F.create_map(*[x for key, col in meta for x in (F.lit(key), col)])
    return sends.where(condition).select(
        F.substring(F.sha2(F.concat_ws("|", "campaign_id", "contact_id", F.lit(event_type)), 256), 1, 16).alias("event_id"),
        "campaign_id",
        "contact_id",
        F.lit(event_type).alias("event_type"),
        F.timestamp_seconds(F.col(ts_col)).alias("event_date"),
        meta_map.alias("metadata"),
    )

ab, ctry = ("ab_variant", F.col("ab_variant")), ("country", F.col("country"))
dev, cli = ("device", F.col("device")), ("email_client", F.col("email_client"))

events = reduce(DataFrame.unionByName, [
    build_events("sent",         F.lit(True),             "t_sent",      [ab, ctry]),
    build_events("delivered",    F.col("is_delivered"),   "t_delivered", [ab, ctry]),
    build_events("bounced",      ~F.col("is_delivered"),  "t_bounced",   [ab, ("bounce_type", F.col("bounce_type"))]),
    build_events("opened",       F.col("is_opened"),      "t_opened",    [ab, dev, cli]),
    build_events("clicked",      F.col("is_clicked"),     "t_clicked",   [ab, dev, cli, ("link_id", F.col("link_id"))]),
    build_events("unsubscribed", F.col("is_unsub"),       "t_unsub",     [ab, ("reason", F.col("unsub_reason"))]),
    build_events("spam_report",  F.col("is_spam"),        "t_spam",      [ab, cli]),
])

display(events.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Customer feedback (118 free-text comments) + a hidden answer key
# MAGIC Feedback is plain text with **no labels**: in Step 5 an LLM (`ai_analyze_sentiment`, `ai_classify`) will work
# MAGIC out the sentiment and theme. Because we wrote the texts, we also know the *true* answers. We save them in a
# MAGIC separate table `raw_feedbacks_labels` so you can **measure how accurate the AI is**, a habit that
# MAGIC impresses in industry (nobody should trust an AI output they haven't evaluated). The app never reads it.

# COMMAND ----------

FEEDBACK = {
    ("negative", "too frequent"): [
        "I am getting emails from you almost every day. Please slow down.",
        "Way too many emails this week, I am close to unsubscribing.",
        "Three emails in two days about the same sale is too much.",
        "Your emails are flooding my inbox. Once a week would be plenty.",
    ],
    ("negative", "misleading subject line"): [
        "The subject said 70% off everything but almost nothing was actually discounted.",
        "Felt like clickbait. The subject line promised far more than the email delivered.",
        "Subject line was all caps and screaming at me, then the offer was tiny.",
        "Last chance? You sent the same last chance email three times.",
    ],
    ("negative", "irrelevant content"): [
        "None of these products are relevant to my business.",
        "Why am I getting student offers? I am not a student.",
        "This email had nothing to do with what I signed up for.",
        "Generic content, nothing tailored to my industry.",
    ],
    ("negative", "broken link or technical issue"): [
        "The main button in the email led to a page not found error.",
        "Images did not load on my phone and the layout was broken.",
        "Clicked the offer link twice and it just spun forever.",
        "The unsubscribe link did not work, which is frustrating.",
    ],
    ("negative", "pricing"): [
        "The so-called discount is still more expensive than your competitors.",
        "Guaranteed lowest price is not true, I found it cheaper elsewhere.",
        "Prices went up right before the sale, so the deal is not real.",
    ],
    ("positive", "useful content"): [
        "Really helpful tips, I shared the onboarding email with my team.",
        "Loved the customer story, very practical and well written.",
        "The newsletter is one of the few I actually read every month.",
        "Great webinar invite, clear agenda and easy to register.",
    ],
    ("positive", "good offer"): [
        "Nice early access deal, I already placed an order.",
        "The student discount was easy to claim, thank you!",
        "Good referral reward, I invited two colleagues.",
        "Welcome back offer was generous and well timed.",
    ],
    ("neutral", "question or request"): [
        "Can I change how often I receive these emails?",
        "Is the webinar going to be recorded for later viewing?",
        "Does the discount apply to items already in my cart?",
        "Please update my company name in your records.",
    ],
}
NEG_KEYS = [k for k in FEEDBACK if k[0] == "negative"]
OTHER_KEYS = [k for k in FEEDBACK if k[0] != "negative"]

camp_by_id = {r[0]: r for r in camp_rows}
weak_ids = [f"CMP-{i:04d}" for i in WEAK]
other_ids = [c for c in camp_by_id if c not in weak_ids]


def contact_in_segment(segment):
    """Pick a contact id from a segment, using the same `id % 6` rule as the contacts table."""
    idx = SEGMENTS.index(segment)
    return f"C{6 * rng.randrange(1, N_CONTACTS // 6) + idx:05d}"


fb_rows, label_rows = [], []
plan = [(c, True) for c in weak_ids for _ in range(8)] + [(rng.choice(other_ids), False) for _ in range(118 - 8 * len(weak_ids))]
for n, (cid, is_weak) in enumerate(plan, start=1):
    if is_weak:
        key = rng.choice(NEG_KEYS) if rng.random() < 0.9 else rng.choice(OTHER_KEYS)
    else:
        r = rng.random()
        key = rng.choice(NEG_KEYS) if r < 0.30 else rng.choice([k for k in OTHER_KEYS if k[0] == ("positive" if r < 0.80 else "neutral")])
    _, _, _, _, _, seg, _, _, start, _ = camp_by_id[cid]
    created = dt.datetime.combine(start, dt.time(rng.randint(7, 22), rng.randint(0, 59))) + dt.timedelta(days=rng.randint(1, 10))
    fid = f"FB-{n:04d}"
    fb_rows.append((fid, cid, contact_in_segment(seg), rng.choice(FEEDBACK[key]),
                    rng.choice(["email reply", "survey", "web form"]), created))
    label_rows.append((fid, key[0], key[1]))

raw_feedbacks = spark.createDataFrame(fb_rows,
    "feedback_id STRING, campaign_id STRING, contact_id STRING, feedback_text STRING, source STRING, created_at TIMESTAMP")
raw_feedbacks_labels = spark.createDataFrame(label_rows, "feedback_id STRING, true_sentiment STRING, true_theme STRING")

display(raw_feedbacks)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Support issues (for the stretch goal "issue triage")

# COMMAND ----------

ISSUES = [
    "Unsubscribe link returns an error page.",
    "I unsubscribed last week but still receive emails.",
    "Email greeted me with the wrong first name.",
    "Please delete all my personal data under GDPR.",
    "Discount code from the email is rejected at checkout.",
    "Receiving duplicate copies of every campaign email.",
    "Links in the email open a blank page on mobile.",
    "I was charged full price although the email promised a discount.",
    "How do I change my email preferences to monthly only?",
    "Emails are going to my spam folder, can you check your sender settings?",
]
issue_rows = []
for n in range(1, 76):
    cid = rng.choice(weak_ids) if rng.random() < 0.4 else rng.choice(other_ids)
    _, _, _, _, _, seg, _, _, start, _ = camp_by_id[cid]
    created = dt.datetime.combine(start, dt.time(rng.randint(7, 22), rng.randint(0, 59))) + dt.timedelta(days=rng.randint(0, 12))
    issue_rows.append((f"ISS-{n:04d}", cid, contact_in_segment(seg), rng.choice(ISSUES),
                       rng.choices(["open", "in_progress", "resolved"], [35, 20, 45])[0], created))

raw_issues = spark.createDataFrame(issue_rows,
    "issue_id STRING, campaign_id STRING, contact_id STRING, issue_text STRING, status STRING, created_at TIMESTAMP")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Save everything as Delta tables in Unity Catalog
# MAGIC * `saveAsTable("catalog.schema.table")` writes a **managed Delta table**: Databricks stores the files and
# MAGIC   Unity Catalog tracks the table, its permissions and its lineage.
# MAGIC * `mode("overwrite")` replaces the table on re-run (so this notebook is idempotent).
# MAGIC * `COMMENT ON TABLE` documents it; Genie reads these comments later to understand your data.

# COMMAND ----------

def save(df, name, comment):
    full_name = f"{SRC}.{name}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name)
    spark.sql(f"COMMENT ON TABLE {full_name} IS '{comment}'")
    print(f"saved {full_name:55s} {spark.table(full_name).count():>8,} rows")

save(contacts.drop("id"), "contacts", "Synthetic email contacts (fictional people, example.com emails). One row per contact.")
save(campaigns, "campaigns", "Email campaigns: name, description, subject line, target segment, cost and dates. One row per campaign.")
save(events, "events", "Email event log, one row per event (sent, delivered, bounced, opened, clicked, unsubscribed, spam_report). metadata is a MAP of event-specific details.")
save(raw_feedbacks, "raw_feedbacks", "Free-text customer feedback about campaigns, unlabelled.")
save(raw_feedbacks_labels, "raw_feedbacks_labels", "Answer key with the true sentiment and theme of each feedback. Only for evaluating AI accuracy, never shown in the app.")
save(raw_issues, "raw_issues", "Customer support issues linked to campaigns.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · ✅ Checks: does the data look right?
# MAGIC Run these and compare with the expected values in `LEARNING_GUIDE.md`. `assert` stops the notebook with an
# MAGIC error if a rule is broken: the simplest possible data test.

# COMMAND ----------

# The PDF's starter query, pointed at our table. Expect roughly: sent ~94k, delivered ~88k, opened ~24k, clicked ~3.4k
display(spark.sql(f"""
    SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT contact_id) AS contacts
    FROM {SRC}.events
    GROUP BY event_type ORDER BY events DESC
"""))

# COMMAND ----------

counts = {r["event_type"]: r["n"] for r in
          spark.table(f"{SRC}.events").groupBy("event_type").agg(F.count("*").alias("n")).collect()}
print(counts)
assert counts["sent"] >= counts["delivered"] >= counts["opened"] >= counts["clicked"] > 0, "Funnel is not monotonic!"
assert counts["sent"] == counts["delivered"] + counts["bounced"], "Every send must be delivered or bounced"
assert spark.table(f"{SRC}.campaigns").count() == 100
assert spark.table(f"{SRC}.raw_feedbacks").count() == 118
assert spark.table(f"{SRC}.events").select("event_id").distinct().count() == sum(counts.values()), "event_id not unique"
print(f"✅ All checks passed. Total events: {sum(counts.values()):,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Did the story come through? The 5 weakest campaigns by click rate should be CMP-0007, 0023, 0042, 0058, 0081.

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.campaign_id, c.name, c.subject_line,
           COUNT_IF(e.event_type = 'delivered') AS delivered,
           ROUND(COUNT_IF(e.event_type = 'opened')  / COUNT_IF(e.event_type = 'delivered') * 100, 1) AS open_rate_pct,
           ROUND(COUNT_IF(e.event_type = 'clicked') / COUNT_IF(e.event_type = 'delivered') * 100, 2) AS click_rate_pct
    FROM {SRC}.events e JOIN {SRC}.campaigns c USING (campaign_id)
    GROUP BY ALL
    ORDER BY click_rate_pct ASC
    LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Peek inside the MAP column: which keys exist for each event type?

# COMMAND ----------

display(spark.sql(f"""
    SELECT event_type, key, COUNT(*) AS n
    FROM {SRC}.events
    LATERAL VIEW explode(map_keys(metadata)) AS key
    GROUP BY ALL ORDER BY event_type, key
"""))
