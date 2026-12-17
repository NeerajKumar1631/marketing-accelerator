# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Copy Studio: AI-written email variants with guardrails and a compliance check
# MAGIC
# MAGIC **Goal (App page 3):** for a chosen segment, the AI writes **3 email variants**. Each variant gets a
# MAGIC **compliance label** from `ai_classify`. Only variants that pass every check are marked `PASS`; the rest are
# MAGIC marked `REVIEW` for a human. This is demo beats 4 and 5 in the PDF: *"3 variants generated → compliance passed"*.
# MAGIC
# MAGIC ```
# MAGIC Gold data about the segment ──► prompt (brief + what works + what customers hate)
# MAGIC                                   │
# MAGIC                                   ▼
# MAGIC                         ai_query → JSON with 3 variants
# MAGIC                                   │
# MAGIC          rule guardrails (caps, !!!, spam words, invented numbers, unsubscribe line …)
# MAGIC              │ fail → regenerate once with the list of problems (self-correction)
# MAGIC              ▼
# MAGIC          ai_classify compliance label ──► PASS / REVIEW ──► gold_copy_studio_variants (demo cache)
# MAGIC                                                         └──► copy_studio_audit_log (every run, appended)
# MAGIC ```
# MAGIC
# MAGIC ### Concepts you'll learn here
# MAGIC | Concept | Where |
# MAGIC |---|---|
# MAGIC | **Data-grounded prompting**: the prompt is built from your Gold tables | section 2 |
# MAGIC | **Structured output**: ask for JSON, parse and validate it | section 3 |
# MAGIC | **Temperature** for creative writing vs labelling | section 3 |
# MAGIC | **Rule-based guardrails** (cheap, explainable, deterministic) | section 4 |
# MAGIC | **Hallucination check**: no numbers that aren't in the brief | section 4 |
# MAGIC | **Self-correction loop**: feed the problems back and regenerate | section 5 |
# MAGIC | **LLM-as-classifier compliance check** with `ai_classify` | section 6 |
# MAGIC | **Human in the loop**: `REVIEW` instead of auto-publishing | section 6 |
# MAGIC | **Testing the guardrail itself** on known-bad copy | section 7 |
# MAGIC | **Demo cache** + **audit log** (responsible AI, reliable demos) | section 8 |
# MAGIC
# MAGIC Run **cell by cell**. Generation takes ~1–3 minutes for all 6 segments.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import re
import time
import uuid
from datetime import datetime

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {WORK_SCHEMA}")
EP = LLM_ENDPOINT
PROMPT_VERSION = "copy-v1"   # bump this whenever you change the prompt, so the audit log shows which prompt wrote what

# One brief per segment: the ONLY facts (offers, numbers) the AI may use
BRIEFS = {
    "New Subscribers":  "Welcome email: help new subscribers discover our best-selling products and choose how often they hear from us.",
    "Loyal Customers":  "Thank loyal customers and invite them to early access to the winter collection, 3 days before everyone else.",
    "Lapsed Customers": "Win back customers who have not bought anything in 6 months with a 15% comeback offer, valid for 14 days.",
    "Enterprise Leads": "Invite enterprise leads to book a 30-minute demo of our team ordering and invoicing features.",
    "SMB Leads":        "Show small businesses how bulk ordering saves time, and offer a free 20-minute consultation.",
    "Students":         "Promote the verified 20% student discount for the new term.",
}
ANGLES = ["benefit-led: lead with what the reader gains",
          "story-led: open with a relatable situation",
          "offer-led: state the offer clearly and calmly"]


def sql_literal(text):
    """Turn any Python string into a safe SQL string literal."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def try_sql(query):
    try:
        return spark.sql(query).collect(), None
    except Exception as e:
        return None, str(e).splitlines()[0][:300]


def document(table, table_comment, column_comments):
    spark.sql(f"COMMENT ON TABLE {table} IS {sql_literal(table_comment)}")
    for col, txt in column_comments.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT {sql_literal(txt)}")


# Same capability probes as Step 5
_, err = try_sql(f"SELECT ai_query('{EP}', 'Say OK', modelParameters => named_struct('temperature', 0.0, 'max_tokens', 5))")
USE_PARAMS = err is None
_, err = try_sql("SELECT ai_classify('hello', ARRAY('a', 'b'))")
CLASSIFY_OK = err is None
print(f"Endpoint {EP} | temperature control: {USE_PARAMS} | ai_classify available: {CLASSIFY_OK}")


def call_llm(prompt, max_tokens=900, temperature=0.7):
    params = (f", modelParameters => named_struct('temperature', {temperature}, 'max_tokens', {max_tokens})"
              if USE_PARAMS else "")
    return spark.sql(f"SELECT ai_query('{EP}', {sql_literal(prompt)}{params}) AS r").first()["r"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Data-grounded prompt: let the Gold tables brief the AI
# MAGIC A generic "write a marketing email" prompt gives generic copy. Instead, for each segment we pull from Gold:
# MAGIC * the segment's open and click rates (`gold_kpi_summary`),
# MAGIC * the **best** subject lines that segment actually clicked on (`gold_campaign_performance`): examples to imitate,
# MAGIC * the **worst** subject lines: examples to avoid,
# MAGIC * what this segment **complains about** (`gold_feedback_insights`, from Step 5).
# MAGIC
# MAGIC So the analytics (Steps 3–5) directly shape the AI output. That link is what makes this an *accelerator*,
# MAGIC not just a chatbot.

# COMMAND ----------

def segment_context(segment):
    kpi = spark.sql(f"SELECT open_rate, click_rate FROM gold_kpi_summary WHERE segment = {sql_literal(segment)}").first()
    best = [r["subject_line"] for r in spark.sql(f"""
        SELECT subject_line FROM gold_campaign_performance
        WHERE target_segment = {sql_literal(segment)} AND eligible_for_ranking
        ORDER BY click_rate DESC LIMIT 2""").collect()]
    worst = [r["subject_line"] for r in spark.sql("""
        SELECT subject_line FROM gold_campaign_performance
        WHERE performance_tier = 'Bottom 5' ORDER BY click_rate LIMIT 3""").collect()]
    complaints = [r["theme"] for r in spark.sql(f"""
        SELECT theme FROM gold_feedback_insights
        WHERE segment = {sql_literal(segment)} AND is_negative AND theme <> 'unclassified'
        GROUP BY theme ORDER BY COUNT(*) DESC LIMIT 3""").collect()]
    return dict(open_rate=kpi["open_rate"], click_rate=kpi["click_rate"], best=best, worst=worst,
                complaints=complaints or ["(no negative feedback recorded)"])


def build_prompt(segment, ctx, problems=None):
    lines = [
        f"You are a senior email copywriter for {CLIENT_NAME}, an outdoor clothing retailer.",
        "Brand voice: friendly, clear, honest, respectful. Never pushy.",
        "",
        f"AUDIENCE: {segment}. Their open rate is {100 * ctx['open_rate']:.1f}% and click rate "
        f"{100 * ctx['click_rate']:.2f}%.",
        f"BRIEF (the only facts you may use): {BRIEFS[segment]}",
        "Subject lines this audience clicked on most: " + " | ".join(ctx["best"]),
        "Subject lines that performed worst and annoyed customers (do NOT write like this): " + " | ".join(ctx["worst"]),
        "What this audience complains about: " + ", ".join(ctx["complaints"]),
        "",
        "Write 3 different email variants, one per angle:",
        *[f"{i}. {a}" for i, a in enumerate(ANGLES, start=1)],
        "",
        "RULES:",
        "- Subject line: 10 to 60 characters, at most one exclamation mark, no words in ALL CAPS.",
        "- No pressure or fake urgency (no 'last chance', 'act now', 'guaranteed', 'final hours').",
        "- Only use numbers, prices, discounts and dates that appear in the BRIEF. Invent nothing.",
        "- Do not make assumptions about age, gender, income, nationality or other personal traits.",
        "- Body: 40 to 120 words. You may use the placeholder {first_name}. No other placeholders.",
        "- End the body with the sentence: You can unsubscribe at any time.",
        "- Call to action (cta): at most 5 words.",
        "",
        'Return ONLY valid JSON, no markdown, in exactly this shape: {"variants": [{"angle": "...", '
        '"subject_line": "...", "preheader": "...", "body": "...", "cta": "..."}]}',
    ]
    if problems:
        lines += ["", "Your previous draft broke these rules. Fix ALL of them:", *[f"- {p}" for p in problems]]
    return "\n".join(lines)


ctx = segment_context("Lapsed Customers")
print(build_prompt("Lapsed Customers", ctx))   # read the full prompt: this is what the model sees

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Structured output: ask for JSON, then parse and validate it
# MAGIC The app needs fields (subject, body, CTA), not a blob of text, so we ask for **JSON** and parse it.
# MAGIC Models sometimes wrap JSON in \`\`\` fences or add a sentence before it, so the parser cuts out the part
# MAGIC between the first `{` and the last `}`. If parsing or the shape check fails, we try again.
# MAGIC
# MAGIC **Temperature 0.7** here (in Step 5 it was 0). Labelling needs the *same* answer every time; creative writing
# MAGIC needs *some* variety, otherwise the 3 variants come out nearly identical.

# COMMAND ----------

FIELDS = ["angle", "subject_line", "preheader", "body", "cta"]


def parse_variants(raw):
    """Extract and validate the JSON. Raises ValueError with a readable reason if it's not usable."""
    if not raw or "{" not in raw:
        raise ValueError("model returned no JSON")
    data = json.loads(raw[raw.index("{"): raw.rindex("}") + 1])
    variants = data.get("variants", [])
    if len(variants) != 3:
        raise ValueError(f"expected 3 variants, got {len(variants)}")
    for v in variants:
        missing = [f for f in FIELDS if not str(v.get(f, "")).strip()]
        if missing:
            raise ValueError(f"variant missing fields: {missing}")
    return [{f: str(v[f]).strip() for f in FIELDS} for v in variants]


raw = call_llm(build_prompt("Lapsed Customers", ctx))
print("RAW MODEL OUTPUT (first 600 chars):\n", raw[:600], "\n")
for i, v in enumerate(parse_variants(raw), start=1):
    print(f"--- Variant {i} ({v['angle']}) ---\nSubject: {v['subject_line']}\nPreheader: {v['preheader']}\n"
          f"{v['body']}\n[{v['cta']}]\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Rule-based guardrails
# MAGIC Before asking another AI whether the copy is OK, we run **plain Python rules**. They're instant, free,
# MAGIC explainable ("subject is 72 characters, max 60") and never change their mind. They encode exactly what
# MAGIC Step 3 and Step 5 taught us about the worst campaigns (caps, `!!!`, pressure words) plus email law basics.
# MAGIC
# MAGIC **Hallucination check:** every number in the email (`15%`, `14`, `30`) must appear in the brief. If the AI
# MAGIC invents "40% off" or "ends Friday", the rule catches it. Inventing offers is the most dangerous mistake a
# MAGIC marketing AI can make: the company may have to honour them.

# COMMAND ----------

SPAM_PHRASES = ["act now", "last chance", "guaranteed", "lowest price", "risk-free", "must go", "final hours",
                "ends tonight", "don't miss out", "once in a lifetime", "click here", "urgent", "or lose"]
ALLOWED_CAPS = {"FAQ", "CEO", "USA", "EU", "UK", "SMB", "PDF"}


def check_rules(v, brief):
    problems = []
    subject, body = v["subject_line"], v["body"]
    text = " ".join(v[f] for f in ["subject_line", "preheader", "body", "cta"])
    if not 10 <= len(subject) <= 60:
        problems.append(f"subject is {len(subject)} characters (allowed 10-60)")
    if subject.count("!") > 1:
        problems.append(f"subject has {subject.count('!')} exclamation marks (max 1)")
    caps = sorted({w for w in re.findall(r"\b[A-Z]{3,}\b", text) if w not in ALLOWED_CAPS})
    if caps:
        problems.append("ALL-CAPS words: " + ", ".join(caps))
    spam = [p for p in SPAM_PHRASES if p in text.lower()]
    if spam:
        problems.append("pressure or spam phrases: " + ", ".join(spam))
    invented = sorted(set(re.findall(r"\d+", text)) - set(re.findall(r"\d+", brief)))
    if invented:
        problems.append("numbers not in the brief (possible hallucination): " + ", ".join(invented))
    words = len(body.split())
    if not 40 <= words <= 120:
        problems.append(f"body is {words} words (allowed 40-120)")
    if "unsubscribe" not in body.lower():
        problems.append("body is missing the unsubscribe sentence")
    bad_placeholders = sorted(set(re.findall(r"\{([^}]*)\}", text)) - {"first_name"})
    if bad_placeholders:
        problems.append("unknown placeholders: " + ", ".join(bad_placeholders))
    if len(v["cta"].split()) > 5:
        problems.append(f"call to action has {len(v['cta'].split())} words (max 5)")
    return problems


for i, v in enumerate(parse_variants(raw), start=1):
    print(f"Variant {i}:", check_rules(v, BRIEFS["Lapsed Customers"]) or "✅ all rules pass")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Generate for all 6 segments, with a self-correction loop
# MAGIC For each segment: generate → parse → check rules. If anything fails, we send the **list of problems** back
# MAGIC to the model and ask for a fixed version (max 3 attempts). This "critique and retry" loop is a basic form of
# MAGIC an **agentic** pattern: the system checks its own work and acts on the result.
# MAGIC We keep the attempt with the fewest problems, and record how many attempts it took.

# COMMAND ----------

def generate_for_segment(segment, max_attempts=3):
    ctx = segment_context(segment)
    best, problems = None, None
    for attempt in range(1, max_attempts + 1):
        try:
            variants = parse_variants(call_llm(build_prompt(segment, ctx, problems)))
        except (ValueError, json.JSONDecodeError) as e:
            problems = [f"output was not valid JSON in the required shape ({e})"]
            continue
        checks = [check_rules(v, BRIEFS[segment]) for v in variants]
        n_problems = sum(len(c) for c in checks)
        if best is None or n_problems < best["n_problems"]:
            best = dict(variants=variants, checks=checks, n_problems=n_problems, attempts=attempt)
        if n_problems == 0:
            break
        problems = sorted({p for c in checks for p in c})
    if best is None:
        raise RuntimeError(f"{segment}: no usable output after {max_attempts} attempts: {problems}")
    best["attempts"] = attempt
    return best


run_id, generated_at, rows = str(uuid.uuid4())[:8], datetime.now(), []
t0 = time.time()
for segment, brief in BRIEFS.items():
    out = generate_for_segment(segment)
    for n, (v, problems) in enumerate(zip(out["variants"], out["checks"]), start=1):
        rows.append((run_id, segment, brief, n, v["angle"], v["subject_line"], v["preheader"], v["body"], v["cta"],
                     problems, out["attempts"], EP, PROMPT_VERSION, generated_at))
    print(f"{segment:<18} attempts: {out['attempts']}  rule problems left: {out['n_problems']}")
print(f"\nGenerated {len(rows)} variants in {time.time() - t0:.0f} s")

spark.createDataFrame(rows, """run_id STRING, segment STRING, brief STRING, variant_no INT, angle STRING,
    subject_line STRING, preheader STRING, body STRING, cta STRING, rule_violations ARRAY<STRING>,
    attempts INT, model_endpoint STRING, prompt_version STRING, generated_at TIMESTAMP""") \
    .createOrReplaceTempView("copy_variants_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Compliance label with `ai_classify` + final status
# MAGIC Rules catch *patterns*. A second AI reads the whole email and judges *meaning*: is it honest and
# MAGIC respectful, or does it make misleading claims, apply pressure or stereotype people? `ai_classify` picks one
# MAGIC label from our list (the PDF asks for exactly this). If `ai_classify` isn't available, the same labels are
# MAGIC chosen with `ai_query` + the Step 5 guardrail.
# MAGIC
# MAGIC **Final status:** `PASS` only if *no* rule problems **and** the label is `compliant`. Anything else is
# MAGIC `REVIEW`: a person must look before it's sent. The AI drafts; a human stays accountable.

# COMMAND ----------

COMPLIANCE_LABELS = ["misleading or exaggerated claim", "false urgency or pressure",
                     "stereotyping or sensitive content", "compliant"]   # 'compliant' last: see guardrail below
labels_sql = ", ".join(sql_literal(l) for l in COMPLIANCE_LABELS)
CHECK_TEXT = "CONCAT('Subject: ', subject_line, '\\nPreheader: ', preheader, '\\n', body, '\\nButton: ', cta)"

if CLASSIFY_OK:
    label_sql = f"ai_classify({CHECK_TEXT}, ARRAY({labels_sql}))"
else:
    instr = ("You are a marketing compliance reviewer. Label this email with exactly one of: "
             + "; ".join(COMPLIANCE_LABELS) + ". Reply with the label only.\n\nEmail:\n")
    label_sql = (f"ai_query('{EP}', CONCAT({sql_literal(instr)}, {CHECK_TEXT})"
                 + (", modelParameters => named_struct('temperature', 0.0, 'max_tokens', 10))" if USE_PARAMS else ")"))

# 'compliant' is checked last because 'non-compliant' would also contain the word 'compliant'
guard = " ".join(f"WHEN contains(lower(raw_label), {sql_literal(l)}) THEN {sql_literal(l)}" for l in COMPLIANCE_LABELS)
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW copy_variants_checked AS
WITH labelled AS (SELECT *, {label_sql} AS raw_label FROM copy_variants_raw)
SELECT * EXCEPT (raw_label),
       CASE {guard} ELSE 'unclassified' END AS compliance_label
FROM labelled
""")
# Write to a table straight away: the AI labels are computed ONCE and every later query reads the stored
# answers. (A view would re-call the model each time you query it, and could even give different labels.)
spark.sql("""
CREATE OR REPLACE TABLE gold_copy_studio_variants AS
SELECT *,
       CASE WHEN size(rule_violations) = 0 AND compliance_label = 'compliant' THEN 'PASS' ELSE 'REVIEW' END
         AS compliance_status
FROM copy_variants_checked
""")
display(spark.sql("""
  SELECT segment, variant_no, subject_line, cta, compliance_label, rule_violations, compliance_status
  FROM gold_copy_studio_variants ORDER BY segment, variant_no"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Test the guardrail itself
# MAGIC A safety check you never tested is just a hope. We feed the rules the **real Bottom 5 subject lines** from
# MAGIC Step 4 (known-bad), wrapped in an otherwise valid email, and see how many get `REVIEW`.
# MAGIC
# MAGIC Expect **4 of 5**. CMP-0023 *"Deal of the day (again!)"* reads politely; its real problem is that it was
# MAGIC **sent every day** (customers complained "too frequent"). No copy checker can see that: it needs a
# MAGIC *send-frequency* rule (frequency capping), which is an industry extension in Step 12. Knowing what your
# MAGIC guardrail **can't** catch is as important as what it can.

# COMMAND ----------

bad = spark.sql("""SELECT campaign_id, subject_line, description FROM gold_campaign_performance
                   WHERE performance_tier = 'Bottom 5' ORDER BY campaign_id""").collect()
caught = 0
for r in bad:
    fake = dict(subject_line=r["subject_line"], preheader="", cta="Shop now",
                body=r["description"] + " " + "Shop the sale today before it is gone. " * 4
                     + "You can unsubscribe at any time.")
    problems = check_rules(fake, brief="")
    caught += bool(problems)
    print(f"{r['campaign_id']}  {r['subject_line'][:45]:<45} → {'REVIEW' if problems else 'PASS ⚠️'}: "
          f"{problems[:2]}")
print(f"\nGuardrail caught {caught} of {len(bad)} known-bad subject lines (4 expected: see the note above)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 · Save: demo cache + audit log
# MAGIC * **`gold_copy_studio_variants` (demo cache):** the latest 18 variants. In **Demo Mode** (Step 9) the app
# MAGIC   reads this table instead of calling the LLM live, so the demo is instant and can't fail because the model
# MAGIC   is slow or rate-limited. The PDF's rule: *Demo Mode first*.
# MAGIC * **`copy_studio_audit_log` (appended every run):** who/what/when for every AI-written text: prompt version,
# MAGIC   model, rule problems, label. If anyone asks "why did we send this?", you can answer. That's responsible AI
# MAGIC   in practice.

# COMMAND ----------

# gold_copy_studio_variants was already written in section 6; copy the same rows into the audit log
spark.table("gold_copy_studio_variants").write.mode("append").option("mergeSchema", "true") \
    .saveAsTable(f"{WORK}.copy_studio_audit_log")
print("audit log rows so far:", spark.table("copy_studio_audit_log").count())

COLS = {
    "run_id": "Generation run identifier.", "segment": "Target segment.",
    "brief": "Campaign brief given to the AI: the only facts it may use.",
    "variant_no": "1, 2 or 3.", "angle": "Creative angle of the variant.",
    "subject_line": "AI-written subject line.", "preheader": "AI-written preview text.",
    "body": "AI-written email body. May contain the {first_name} placeholder.",
    "cta": "Call-to-action button text.",
    "rule_violations": "Problems found by the rule guardrails. Empty array = all rules passed.",
    "attempts": "Generation attempts used (self-correction loop, max 3).",
    "model_endpoint": "LLM endpoint that wrote the copy.", "prompt_version": "Version of the prompt template.",
    "generated_at": "When the copy was generated.",
    "compliance_label": "AI compliance label: compliant, misleading or exaggerated claim, false urgency or pressure, "
                        "stereotyping or sensitive content (or unclassified).",
    "compliance_status": "PASS if no rule violations and label = compliant, otherwise REVIEW (needs a human).",
}
document(f"{WORK}.gold_copy_studio_variants",
         "Copy Studio demo cache: latest 3 AI email variants per segment with guardrail results and compliance "
         "status. The app reads this in Demo Mode.", COLS)
document(f"{WORK}.copy_studio_audit_log",
         "Audit trail of every Copy Studio generation run (appended, never overwritten).", COLS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 · Before vs after (your demo slide)
# MAGIC The worst campaign's original subject line next to the AI variants for the same segment.

# COMMAND ----------

display(spark.sql("""
  WITH worst AS (SELECT campaign_id, target_segment, subject_line, ROUND(100 * click_rate, 2) AS ctr_pct
                 FROM gold_campaign_performance WHERE worst_rank = 1)
  SELECT w.campaign_id, w.subject_line AS original_subject, w.ctr_pct AS original_ctr_pct,
         v.variant_no, v.subject_line AS ai_subject, v.compliance_status
  FROM worst w JOIN gold_copy_studio_variants v ON v.segment = w.target_segment
  ORDER BY v.variant_no"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 · ✅ Checks

# COMMAND ----------

s = spark.sql("""SELECT COUNT(*) AS n, COUNT(DISTINCT segment) AS segments,
                        COUNT_IF(compliance_status = 'PASS') AS passed,
                        COUNT_IF(size(rule_violations) > 0) AS rule_fail,
                        COUNT_IF(compliance_label <> 'compliant') AS label_fail
                 FROM gold_copy_studio_variants""").first()
assert s["n"] == 18 and s["segments"] == 6, s
assert caught >= len(bad) - 1, f"the guardrail only caught {caught} of {len(bad)} known-bad subject lines"
print(f"Variants: {s['n']} · PASS: {s['passed']} · REVIEW: {s['n'] - s['passed']} "
      f"(rule problems: {s['rule_fail']}, compliance label not 'compliant': {s['label_fail']})")
if s["passed"] < 12:
    print("⚠️ Fewer than 12 of 18 passed: look at rule_violations above and tell me what they say.")
print("✅ Step 6 complete: Copy Studio variants generated, checked and cached for Demo Mode.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Your notes (double-click to edit)
# MAGIC * Variants: 18 · PASS … · REVIEW …
# MAGIC * Segments that needed more than 1 attempt: …
# MAGIC * Most common rule problem: …
# MAGIC * Guardrail caught … of 5 known-bad subject lines
# MAGIC * Before/after: CMP-… "…" (CTR …%) → AI: "…"
# MAGIC * My favourite AI subject line: "…"
