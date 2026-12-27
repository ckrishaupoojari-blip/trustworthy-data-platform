"""Live dashboard for the Trustworthy Data Platform.   Run:  streamlit run dashboard.py"""
import ast, base64, json, os, re, urllib.parse, urllib.request
from collections import Counter
from datetime import datetime, timezone

import altair as alt
import pandas as pd
import pyarrow as pa
import streamlit as st
from deltalake import DeltaTable

LAKE = os.environ.get("LAKE", "lakehouse")
MARQUEZ = os.environ.get("MARQUEZ_URL", "http://localhost:5000")
AIRFLOW = os.environ.get("AIRFLOW_URL", "http://localhost:8080")
MARQUEZ_UI, AIRFLOW_UI = "http://localhost:3000", "http://localhost:8080"
REFRESH = int(os.environ.get("REFRESH_SECONDS", "8"))

st.set_page_config(page_title="Trustworthy Data Platform", page_icon="🛡️", layout="wide")
st.markdown("<style>[data-stale=\"true\"] { opacity: 1 !important; transition: none !important; }</style>",
            unsafe_allow_html=True)


# ---------------------------------------------------------------- data helpers
def _version(path):
    try:
        return DeltaTable(path).version()
    except Exception:
        return None


@st.cache_data(show_spinner=False, max_entries=32)
def _load(path, version, columns):
    return DeltaTable(path).to_pyarrow_table(columns=list(columns) if columns else None).to_pandas()


def load(name, columns=None):
    """Read a Delta table as a DataFrame (cached per table version). None if it does not exist."""
    path = f"{LAKE}/{name}"
    v = _version(path)
    if v is None:
        return None
    try:
        return _load(path, v, tuple(columns) if columns else None)
    except Exception:
        return None


def row_count(name):
    """Row count from Delta metadata - fast even for millions of rows."""
    try:
        acts = pa.table(DeltaTable(f"{LAKE}/{name}").get_add_actions(flatten=True))
        return int(sum(x for x in acts.column("num_records").to_pylist() if x is not None))
    except Exception:
        return None


def ago(ts):
    try:
        secs = (datetime.now(timezone.utc) - datetime.fromisoformat(ts)).total_seconds()
    except Exception:
        return "unknown"
    if secs < 90:
        return f"{int(secs)}s ago"
    if secs < 5400:
        return f"{int(secs // 60)} min ago"
    return f"{secs / 3600:.1f} h ago"


def fmt(n):
    return "-" if n is None else f"{n:,}"


# ---------------------------------------------------------------- incidents
def read_incidents():
    ev = load("incidents/incident_events")
    if ev is None or ev.empty:
        return []
    out = []
    for iid, g in ev.sort_values("ts").groupby("incident_id"):
        by = {r.event: r.detail for r in g.itertuples()}
        status = ("RECOVERED" if "RECOVERED" in by else "RECOVERY FAILED" if "RECOVERY_FAILED" in by
                  else "WAITING FOR HUMAN" if "WAITING_FOR_HUMAN" in by else "IN PROGRESS")
        cause = re.split(r" \(run ", by.get("DETECTED", ""))[0] or "unknown"
        metrics = {}
        if "RECOVERED" in by:
            try:
                metrics = json.loads(by["RECOVERED"])
            except Exception:
                pass
        affected_ds, affected_jobs = [], []
        m = re.search(r"datasets=(\[.*?\]); jobs=(\[.*\])", by.get("BLAST_RADIUS", ""))
        if m:
            try:
                affected_ds, affected_jobs = ast.literal_eval(m.group(1)), ast.literal_eval(m.group(2))
            except Exception:
                pass
        out.append({"id": iid, "start": g["ts"].min(), "status": status, "cause": cause, "metrics": metrics,
                    "datasets": affected_ds, "jobs": affected_jobs, "events": g})
    return sorted(out, key=lambda i: i["start"], reverse=True)


# ---------------------------------------------------------------- pipelines (Airflow) and lineage (Marquez)
def http_json(url, auth=None, timeout=2):
    req = urllib.request.Request(url)
    if auth:
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def pipeline_status():
    try:
        dags = http_json(f"{AIRFLOW}/api/v1/dags?limit=100", ("airflow", "airflow"))["dags"]
        return [(d["dag_id"], d["is_paused"]) for d in dags if "trust-platform" in [t["name"] for t in d.get("tags", [])]]
    except Exception:
        return None


def lineage_dot(incident):
    g = http_json(f"{MARQUEZ}/api/v1/lineage?nodeId={urllib.parse.quote('dataset:lakehouse:gold/daily_city_sales', safe='')}&depth=20")["graph"]
    open_inc = bool(incident) and incident["status"] != "RECOVERED"
    bad = set(incident["datasets"] + incident["jobs"]) if open_inc else set()
    hidden = {"quality/check_results"}
    lines = ['digraph G {', 'rankdir=LR; bgcolor="transparent"; nodesep=0.3; ranksep=0.5;',
             'node [fontname="Helvetica" fontsize=11 style=filled fontcolor="white" color="#00000000"];',
             'edge [color="#9aa0a6"];']
    visible = set()
    for n in g:
        kind, _, name = n["id"].split(":", 2)
        if name in hidden:
            continue
        visible.add(n["id"])
        if name.startswith("staging/"):
            colour = "#475569"             # staging copies: grey
        else:
            colour = "#2563eb" if kind == "dataset" else "#0f766e"
        if name in bad:
            colour = "#dc2626"             # inside the blast radius of an OPEN incident
        shape = "cylinder" if kind == "dataset" else "box"
        lines.append(f'"{n["id"]}" [label="{name}" shape={shape} fillcolor="{colour}"];')
    for n in g:
        for e in n.get("outEdges", []):
            if e["origin"] in visible and e["destination"] in visible:
                lines.append(f'"{e["origin"]}" -> "{e["destination"]}";')
    lines.append("}")
    return "\n".join(lines)


# ---------------------------------------------------------------- page
@st.fragment(run_every=REFRESH)
def render():
    incidents = read_incidents()
    latest = incidents[0] if incidents else None

    st.markdown("## 🛡️ Trustworthy Data Platform")
    st.caption("Contracts at the door · quality gates before publishing · lineage-driven incident response · auto-recovery")

    if latest and latest["status"] in ("IN PROGRESS", "WAITING FOR HUMAN"):
        st.error(f"🚨 **INCIDENT {latest['id']} {latest['status']}** — {latest['cause']}")
    elif latest and latest["status"] == "RECOVERY FAILED":
        st.error(f"🚨 **INCIDENT {latest['id']}: automatic recovery failed — human needed.** {latest['cause']}")
    elif latest:
        st.success(f"✅ All systems healthy. Last incident **{latest['id']}** auto-recovered ({ago(latest['start'])}): {latest['cause']}")
    else:
        st.success("✅ All systems healthy. No incidents recorded.")

    tab_biz, tab_health, tab_inc = st.tabs(["📈 Business (trusted Gold data)", "🩺 Pipeline health & lineage", "🚨 Incidents"])

    # ---------------- business
    with tab_biz:
        gold = load("gold/daily_city_sales")
        if gold is None or gold.empty:
            st.info("Gold table not built yet. Run the orders_pipeline in Airflow.")
        else:
            orders, delivered = int(gold["orders"].sum()), int(gold["delivered_orders"].sum())
            cancelled, revenue = int(gold["cancelled_orders"].sum()), float(gold["revenue"].sum())
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Orders", fmt(orders))
            c2.metric("Revenue (delivered)", f"₹{revenue:,.0f}")
            c3.metric("Avg order value", f"₹{revenue / delivered:,.0f}" if delivered else "-")
            c4.metric("Cancellation rate", f"{100 * cancelled / orders:.1f}%" if orders else "-")
            left, right = st.columns(2)
            with left:
                st.markdown("**Revenue by city**")
                by_city = gold.groupby("city", as_index=False)["revenue"].sum()
                st.altair_chart(alt.Chart(by_city).mark_bar(color="#4CC9F0").encode(
                    x=alt.X("city:N", sort="-y", title=None),
                    y=alt.Y("revenue:Q", scale=alt.Scale(zero=True), title="Revenue (INR)")), width="stretch")
            with right:
                st.markdown("**Orders per day**")
                st.line_chart(gold.groupby("order_date")["orders"].sum())
            rep = load("gold/executive_report")
            if rep is not None and not rep.empty:
                st.markdown("**Executive report: last 7 days** (built by the downstream `revenue_report` pipeline)")
                st.dataframe(rep, hide_index=True, width="stretch")
        st.caption("Gold is only published after every quality check passes (write-audit-publish).")

    # ---------------- health
    with tab_health:
        st.markdown("**Pipelines** (live from Airflow)")
        status = pipeline_status()
        if status is None:
            st.warning("Airflow is not reachable right now.")
        else:
            cols = st.columns(max(len(status), 1))
            for col, (dag, paused) in zip(cols, sorted(status)):
                col.metric(dag, "⏸ PAUSED" if paused else "🟢 running")

        bronze, dlq, silver, gold_rows = row_count("bronze/orders"), row_count("dlq/orders"), row_count("silver/orders"), row_count("gold/daily_city_sales")
        hist = st.session_state.setdefault("bronze_hist", [])
        prev = hist[-1][1] if hist else None
        if bronze is not None and (not hist or hist[-1][1] != bronze or len(hist) < 2):
            hist.append((datetime.now().strftime("%H:%M:%S"), bronze))
            del hist[:-60]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Bronze rows (accepted)", fmt(bronze), None if prev is None or bronze == prev else f"{bronze - prev:+,}")
        c2.metric("DLQ rows (rejected)", fmt(dlq))
        c3.metric("Silver rows", fmt(silver))
        c4.metric("Gold rows", fmt(gold_rows))
        st.caption(f"Quarantine (bad rows isolated, never deleted): {fmt(row_count('quarantine/orders') or 0)} rows")
        if len(hist) > 2:
            st.markdown("**Live ingestion: Bronze row count**")
            st.line_chart(pd.DataFrame(hist, columns=["time", "rows"]).set_index("time"))

        left, right = st.columns(2)
        with left:
            checks = load("quality/check_results")
            st.markdown("**Quality checks**")
            if checks is None or checks.empty:
                st.info("No checks recorded yet.")
            else:
                total, failed = len(checks), int((~checks["passed"]).sum())
                m1, m2 = st.columns(2)
                m1.metric("Pass rate", f"{100 * (total - failed) / total:.1f}%")
                m2.metric("Failed checks (all time)", failed)
                recent = checks.sort_values("checked_at", ascending=False).head(10).copy()
                recent["result"] = recent["passed"].map({True: "✅ PASS", False: "❌ FAIL"})
                st.dataframe(recent[["checked_at", "stage", "check_name", "result", "detail"]], hide_index=True, width="stretch")
        with right:
            st.markdown("**Rejected at the door (DLQ): reasons**")
            d = load("dlq/orders", ["errors"])
            if d is None or d.empty:
                st.info("DLQ is empty: no records violated the data contract.")
            else:
                st.bar_chart(pd.Series(Counter(e for errs in d["errors"] for e in errs.split(";"))))

        try:
            state = json.load(open(f"{LAKE}/state/last_good_bronze_version.json"))
            st.caption(f"Last successful publish: {ago(state['published_at'])} · restore point = Bronze version {state['version']}")
        except Exception:
            pass

        st.markdown("**Lineage: what feeds what** (live from Marquez; red/orange = blast radius of the latest incident)")
        try:
            st.graphviz_chart(lineage_dot(latest), width="stretch")
        except Exception as e:
            st.warning(f"Marquez lineage not reachable ({type(e).__name__}).")
        st.markdown(f"[Open Marquez]({MARQUEZ_UI}) · [Open Airflow]({AIRFLOW_UI})")

    # ---------------- incidents
    with tab_inc:
        if not incidents:
            st.info("No incidents yet. Inject a failure to see the controller respond.")
        else:
            rows = []
            for i in incidents:
                m = i["metrics"]
                rows.append({"incident": i["id"], "status": i["status"], "cause": i["cause"],
                             "detected in (s)": m.get("detect_s"), "contained in (s)": m.get("contain_s"),
                             "recovered in (s)": m.get("recover_s")})
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
            pick = st.selectbox("Incident details", [i["id"] for i in incidents], key="incident_pick")
            inc = next(i for i in incidents if i["id"] == pick)
            left, right = st.columns([3, 2])
            with left:
                st.markdown("**Timeline**")
                ev = inc["events"].copy()
                ev["time"] = ev["ts"].str[11:19]
                ev["detail"] = ev["detail"].str.slice(0, 160)
                st.dataframe(ev[["time", "event", "detail"]], hide_index=True, width="stretch")
            with right:
                st.markdown("**Alert sent to the data owner**")
                try:
                    st.code(open(f"alerts/{inc['id']}.txt").read(), language="text")
                except Exception:
                    st.caption("No alert file found.")

        try:
            comp = json.load(open("evidence/comparison.json"))
            st.markdown("**With vs without the platform** (same failure, measured)")
            st.dataframe(pd.DataFrame(comp), width="stretch")
        except Exception:
            st.caption("Comparison table appears here after the with/without experiment is run.")


render()
