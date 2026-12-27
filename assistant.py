"""Incident Assistant page.   Run:  streamlit run assistant.py --server.port 8503"""
import contextlib, io, sys, time

import streamlit as st

sys.path.insert(0, "src")
import rag

st.set_page_config(page_title="Incident Assistant", page_icon="🤖", layout="wide")
st.markdown("## 🤖 Incident Assistant")
st.caption("Answers come only from your own platform records and always show their sources. "
           "Restricted sources are hidden by role, and outdated sources are excluded.")

EXAMPLES = ["Why did the pipeline fail?", "Which pipelines were paused?", "How long did recovery take?",
            "What should I do when records land in the DLQ?"]

with st.sidebar:
    role = st.radio("Who is asking?", ["engineer", "analyst"], help="Analysts cannot see technical sources.")
    mode = st.radio("Answer style", ["Sources only (instant)", "Local AI model (Ollama)"])
    model = st.text_input("Model", "llama3.2:1b", disabled=not mode.startswith("Local"))
    allow_stale = st.checkbox("Allow stale sources", value=False)
    if st.button("Re-index now"):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rag.index()
        st.success("Index rebuilt.")
        st.code(buf.getvalue()[:500], language="text")
    chunks = rag.read_table("rag/chunks")
    st.caption(f"Index: {len(chunks)} chunks, built {chunks[0]['indexed_at'][:19]} UTC" if chunks else "No index yet. Click Re-index now.")


def set_question(text):
    st.session_state["q"] = text


st.text_input("Ask a question", key="q", placeholder="for example: Why did the pipeline fail?")
for col, ex in zip(st.columns(len(EXAMPLES)), EXAMPLES):
    col.button(ex, on_click=set_question, args=(ex,), key=f"ex_{ex}")

if st.button("Ask", type="primary"):
    q = st.session_state.get("q", "").strip()
    if q:
        with st.spinner("Searching the sources ..."):
            hits, stale = rag.retrieve(q, role, allow_stale=allow_stale)
        result = {"q": q, "role": role, "stale": stale, "hits": hits, "answer": None, "warning": None, "secs": None, "note": None, "ground": []}
        if mode.startswith("Local") and hits:
            system, user = rag.build_prompt(q, hits)
            try:
                with st.spinner("Asking the local model (this can take a minute on CPU) ..."):
                    t0 = time.time()
                    text = rag.ask_ollama(system, user, model)
                    result["secs"] = time.time() - t0
                result["answer"], result["warning"] = text, rag.citation_problems(text, len(hits))
                result["ground"] = rag.grounding_problems(text, hits)
            except Exception as e:
                result["note"] = f"The local model is not available ({type(e).__name__}). Showing the retrieved sources instead."
        if result["answer"] is None:
            result["answer"] = rag.answer_extractive(hits)
        st.session_state["last"] = result

r = st.session_state.get("last")
if r:
    st.markdown(f"**Question:** {r['q']}  _(role: {r['role']})_")
    if r["role"] == "analyst":
        st.info("Analyst role: technical sources are hidden from this answer.")
    if r["stale"]:
        st.warning(f"{len(r['stale'])} source(s) changed since indexing and were excluded: {', '.join(r['stale'][:4])}. "
                   "Click **Re-index now** in the sidebar to refresh.")
    if r["note"]:
        st.warning(r["note"])
    st.markdown("### Answer")
    st.write(r["answer"])
    if r["warning"]:
        st.error(f"Citation check: {r['warning']}. Verify this answer against the sources below.")
    for g in r["ground"]:
        st.warning(f"Claim check: {g}.")
    if r["secs"]:
        st.caption(f"Generated locally in {r['secs']:.0f} s.")
    st.markdown("### Sources")
    for i, h in enumerate(r["hits"], 1):
        with st.expander(f"[S{i}] {h['doc_id']}  ·  {h['source']}  ·  version {h['source_hash']}"):
            st.write(h["text"])
            st.caption(f"access: {h['access']} · indexed {h['indexed_at'][:19]} UTC" + (" · STALE" if h["stale"] else ""))
