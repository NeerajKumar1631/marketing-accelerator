"""Copy Studio prompt: built from Gold data, same design as src/06_copy_studio_ai.py (PROMPT_VERSION copy-v1)."""
from __future__ import annotations

import json

from lib import db

PROMPT_VERSION = "copy-v1"
FIELDS = ["angle", "subject_line", "preheader", "body", "cta"]
ANGLES = ["benefit-led: lead with what the reader gains",
          "story-led: open with a relatable situation",
          "offer-led: state the offer clearly and calmly"]


def segment_context(segment: str) -> dict:
    """What the data says about this segment: rates, best/worst subject lines, top complaints."""
    kpi = db.query(f"SELECT open_rate, click_rate FROM {db.table('gold_kpi_summary')} WHERE segment = :s",
                   {"s": segment}).iloc[0]
    best = db.query(f"""SELECT subject_line FROM {db.table('gold_campaign_performance')}
                        WHERE target_segment = :s AND eligible_for_ranking ORDER BY click_rate DESC LIMIT 2""",
                    {"s": segment})["subject_line"].tolist()
    worst = db.query(f"""SELECT subject_line FROM {db.table('gold_campaign_performance')}
                         WHERE performance_tier = 'Bottom 5' ORDER BY click_rate LIMIT 3""")["subject_line"].tolist()
    complaints = db.query(f"""SELECT theme FROM {db.table('gold_feedback_insights')}
                              WHERE segment = :s AND is_negative AND theme <> 'unclassified'
                              GROUP BY theme ORDER BY COUNT(*) DESC LIMIT 3""", {"s": segment})["theme"].tolist()
    return dict(open_rate=float(kpi["open_rate"]), click_rate=float(kpi["click_rate"]), best=best, worst=worst,
                complaints=complaints or ["(no negative feedback recorded)"])


def build_prompt(client_name: str, segment: str, brief: str, ctx: dict, problems: list[str] | None = None) -> str:
    lines = [
        f"You are a senior email copywriter for {client_name}, an outdoor clothing retailer.",
        "Brand voice: friendly, clear, honest, respectful. Never pushy.",
        "",
        f"AUDIENCE: {segment}. Their open rate is {100 * ctx['open_rate']:.1f}% and click rate "
        f"{100 * ctx['click_rate']:.2f}%.",
        f"BRIEF (the only facts you may use): {brief}",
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


def parse_variants(raw: str) -> list[dict]:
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
