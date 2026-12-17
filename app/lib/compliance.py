"""Guardrails for AI-written copy: deterministic rules + an AI compliance label (same as Step 6)."""
from __future__ import annotations

import re

from lib import db, llm

SPAM_PHRASES = ["act now", "last chance", "guaranteed", "lowest price", "risk-free", "must go", "final hours",
                "ends tonight", "don't miss out", "once in a lifetime", "click here", "urgent", "or lose"]
ALLOWED_CAPS = {"FAQ", "CEO", "USA", "EU", "UK", "SMB", "PDF"}
COMPLIANCE_LABELS = ["misleading or exaggerated claim", "false urgency or pressure",
                     "stereotyping or sensitive content", "compliant"]   # 'compliant' last on purpose


def check_rules(v: dict, brief: str) -> list[str]:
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
    bad = sorted(set(re.findall(r"\{([^}]*)\}", text)) - {"first_name"})
    if bad:
        problems.append("unknown placeholders: " + ", ".join(bad))
    if len(v["cta"].split()) > 5:
        problems.append(f"call to action has {len(v['cta'].split())} words (max 5)")
    return problems


def normalise(raw: str | None) -> str:
    """Guardrail: map free model text to one allowed label, or 'unclassified'."""
    text = (raw or "").lower()
    return next((label for label in COMPLIANCE_LABELS if label in text), "unclassified")


def email_text(v: dict) -> str:
    return f"Subject: {v['subject_line']}\nPreheader: {v['preheader']}\n{v['body']}\nButton: {v['cta']}"


def classify(variants: list[dict]) -> tuple[list[str], str]:
    """Compliance label per variant. Tries ai_classify on the SQL warehouse; falls back to the LLM endpoint."""
    labels_sql = ", ".join(f"'{l}'" for l in COMPLIANCE_LABELS)
    try:
        labels = [normalise(db.query(f"SELECT ai_classify(:t, ARRAY({labels_sql})) AS label",
                                     {"t": email_text(v)})["label"].iloc[0]) for v in variants]
        return labels, "ai_classify (SQL warehouse)"
    except Exception:
        instruction = ("You are a marketing compliance reviewer. Label this email with exactly one of: "
                       + "; ".join(COMPLIANCE_LABELS) + ". Reply with the label only.\n\nEmail:\n")
        labels = [normalise(llm.chat(instruction + email_text(v), max_tokens=10, temperature=0.0)) for v in variants]
        return labels, f"LLM classifier ({llm.LLM_ENDPOINT})"


def status(problems: list[str], label: str) -> str:
    """Human in the loop: PASS only if every rule passed and the AI label is 'compliant'."""
    return "PASS" if not problems and label == "compliant" else "REVIEW"
