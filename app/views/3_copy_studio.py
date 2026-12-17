"""Page 3 · Copy Studio: 3 AI email variants for a segment, each with a compliance label (demo beats 4–5).

Demo Mode: reads the pre-generated, pre-checked variants from gold_copy_studio_variants (Step 6).
Live Mode: builds the prompt from Gold data, calls the LLM, runs the rule guardrails (with one
self-correction retry) and labels each variant with ai_classify.
"""
import json

import streamlit as st

from lib import compliance, db, llm, prompts
from lib.ui import ALL, client_name, demo_mode, md, page_header

page_header("Copy Studio", "AI drafts 3 email variants for a segment. Every draft is checked before anyone sends it.")

cache = db.query(f"""SELECT segment, MAX(brief) AS brief, MAX(generated_at) AS generated_at,
                            MAX(model_endpoint) AS model_endpoint, MAX(prompt_version) AS prompt_version
                     FROM {db.table('gold_copy_studio_variants')} GROUP BY segment ORDER BY segment""")
segments = cache["segment"].tolist()
current = st.session_state.get("segment", ALL)
segment = st.selectbox("Audience segment", segments,
                       index=segments.index(current) if current in segments else 0, key="demo-copy-segment")
default_brief = cache.loc[cache["segment"] == segment, "brief"].iloc[0]

# The brief is the ONLY source of facts the AI may use. Editable in Live Mode.
if st.session_state.get("_brief_for") != segment:
    st.session_state["demo-copy-brief"] = default_brief
    st.session_state["_brief_for"] = segment
brief = st.text_area("Campaign brief (the only facts the AI may use)", key="demo-copy-brief",
                     disabled=demo_mode(), height=80)

if st.button("✨ Generate 3 variants", type="primary", key="demo-copy-generate"):
    if demo_mode():
        rows = db.query(f"""SELECT angle, subject_line, preheader, body, cta, rule_violations, compliance_label,
                                   compliance_status, attempts
                            FROM {db.table('gold_copy_studio_variants')} WHERE segment = :s ORDER BY variant_no""",
                        {"s": segment})
        meta = cache[cache["segment"] == segment].iloc[0]
        variants = [dict(r._asdict(), rule_violations=[] if r.rule_violations is None else list(r.rule_violations))
                    for r in rows.itertuples(index=False)]
        st.session_state["copy_result"] = dict(
            segment=segment, variants=variants,
            source=f"🎬 Demo Mode · pre-generated {meta['generated_at']:%Y-%m-%d %H:%M} by {meta['model_endpoint']} · "
                   f"prompt {meta['prompt_version']} · checked with rules + ai_classify")
    else:
        try:
            with st.status("Writing and checking 3 variants…", expanded=True) as status:
                st.write("📊 Reading what works for this segment from the Gold tables")
                ctx = prompts.segment_context(segment)
                problems, best = None, None
                for attempt in (1, 2):
                    st.write(f"✍️ Drafting (attempt {attempt}) with {llm.LLM_ENDPOINT}")
                    try:
                        drafts = prompts.parse_variants(
                            llm.chat(prompts.build_prompt(client_name(), segment, brief, ctx, problems)))
                    except (ValueError, json.JSONDecodeError) as e:
                        problems = [f"output was not valid JSON in the required shape ({e})"]
                        continue
                    checks = [compliance.check_rules(v, brief) for v in drafts]
                    n_problems = sum(map(len, checks))
                    if best is None or n_problems < best[2]:
                        best = (drafts, checks, n_problems, attempt)
                    if n_problems == 0:
                        break
                    st.write(f"🛡️ Rules found {n_problems} problem(s): asking the model to fix them")
                    problems = sorted({p for c in checks for p in c})
                if best is None:
                    raise RuntimeError("the model did not return usable JSON twice")
                drafts, checks, _, attempts = best
                st.write("⚖️ Labelling compliance")
                labels, method = compliance.classify(drafts)
                status.update(label="Done", state="complete", expanded=False)
            st.session_state["copy_result"] = dict(
                segment=segment,
                variants=[dict(v, rule_violations=c, compliance_label=l,
                               compliance_status=compliance.status(c, l), attempts=attempts)
                          for v, c, l in zip(drafts, checks, labels)],
                source=f"🔴 Live · {llm.LLM_ENDPOINT} · prompt {prompts.PROMPT_VERSION} · rules + {method} · "
                       f"{attempts} attempt(s)")
        except Exception as e:
            st.error(f"Live generation failed: {str(e).splitlines()[0][:200]}. Switch on 🎬 Demo Mode in the "
                     "sidebar to show the pre-generated variants.")

# ── Show the variants ──────────────────────────────────────────────────────────────────────────────────
result = st.session_state.get("copy_result")
if result and result["segment"] == segment:
    variants = result["variants"]
    passed = sum(v["compliance_status"] == "PASS" for v in variants)
    st.subheader(f"{passed} of {len(variants)} variants passed compliance")
    st.caption(result["source"])
    for i, (col, v) in enumerate(zip(st.columns(len(variants)), variants), start=1):
        with col, st.container(border=True, key=f"demo-variant-{i}"):
            st.caption(f"Variant {i} · {v['angle']}")
            st.markdown(f"#### {md(v['subject_line'])}")
            st.caption(md(v["preheader"]))
            st.markdown(md(v["body"].replace("{first_name}", "Alex")))
            st.button(v["cta"], key=f"cta-preview-{i}", disabled=True)
            with st.container(key=f"demo-compliance-{i}"):
                if v["compliance_status"] == "PASS":
                    st.success(f"✅ PASS · {v['compliance_label']}")
                else:
                    st.warning(f"⚠️ REVIEW · {v['compliance_label']}")
                if v["rule_violations"]:
                    with st.expander("Why it needs review"):
                        for p in v["rule_violations"]:
                            st.write(f"• {p}")
    st.caption("PASS = every rule passed **and** the AI compliance label is *compliant*. REVIEW = a person must "
               "check it before sending. {first_name} is shown as “Alex”.")
elif result is None:
    st.info("Pick a segment and click **✨ Generate 3 variants**.", icon="👆")
