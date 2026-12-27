"""Governed RAG assistant for incident response.

  python src/rag.py index                                   build the searchable index (with quality gate)
  python src/rag.py ask "why did the pipeline fail?"        answer from the index, with sources
        [--role engineer|analyst] [--llm none|ollama] [--model llama3.2:1b] [--allow-stale]
  python src/rag.py eval                                    retrieval hit-rate, access-control and citation checks

Governance: every document passes a quality gate before indexing, every chunk records its source and a content
hash (lineage), chunks whose source changed since indexing are flagged STALE and excluded, and chunks are
filtered by the asker's role BEFORE any search, so restricted text can never reach an answer.
"""
import argparse, glob, hashlib, json, math, os, re, sys, time, urllib.request, uuid
from collections import Counter
from datetime import datetime, timezone

import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

LAKE = os.environ.get("LAKE", "lakehouse")
MARQUEZ = os.environ.get("MARQUEZ_URL", "http://localhost:5000")
CHUNKS, REJECTED = f"{LAKE}/rag/chunks", f"{LAKE}/rag/rejected"
STATE = f"{LAKE}/state"
ALLOWED_EMAILS = {"data-team@example.com"}
CHUNK_SCHEMA = pa.schema([(n, pa.string()) for n in
                          ["chunk_id", "doc_id", "kind", "source", "source_hash", "access", "indexed_at", "text"]])
REJECT_SCHEMA = pa.schema([(n, pa.string()) for n in ["doc_id", "kind", "source", "reason", "rejected_at"]])


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()[:12]


def read_table(name):
    try:
        return DeltaTable(f"{LAKE}/{name}").to_pyarrow_table().to_pylist()
    except Exception:
        return None


def doc(doc_id, kind, source, access, text):
    return {"doc_id": doc_id, "kind": kind, "source": source, "access": access, "text": text.strip(), "hash": sha(text)}


# ---------------------------------------------------------------- 1. collect documents from the platform
def incident_docs():
    events = read_table("incidents/incident_events") or []
    by = {}
    for e in sorted(events, key=lambda e: e["ts"]):
        by.setdefault(e["incident_id"], []).append(e)
    for iid, evs in by.items():
        d = {e["event"]: e["detail"] for e in evs}
        cause = re.split(r" \(run ", d.get("DETECTED", ""))[0] or "unknown cause"
        status = ("RECOVERED" if "RECOVERED" in d else "RECOVERY FAILED" if "RECOVERY_FAILED" in d
                  else "WAITING FOR HUMAN" if "WAITING_FOR_HUMAN" in d else "IN PROGRESS")
        when = evs[0]["ts"][:19].replace("T", " ") + " UTC"
        action = " ".join(f"Recovery action: {d[k]}." for k in ("QUARANTINED", "ROLLED_BACK") if k in d)
        parts = [f"Incident {iid} ({when}). Cause: {cause}. Status: {status}."]
        if "RECOVERED" in d:
            try:
                m = json.loads(d["RECOVERED"])
                parts.append(f"The system detected it {m['detect_s']} seconds after the failing quality check, contained it in "
                             f"{m['contain_s']} seconds, and recovered automatically in {m['recover_s']} seconds.")
            except Exception:
                pass
        if action:
            parts.append(action)
        stage = cause.split(".")[0]
        if stage in ("silver", "gold"):
            parts.append(f"The quality gate blocked publishing of the {stage} layer, so the bad data did not reach it.")
        timeline = " | ".join(f"{e['ts'][11:19]} {e['event']}: {e['detail'][:500]}" for e in evs)
        h = sha("".join(e["ts"] + e["event"] + e["detail"] for e in evs))
        yield {**doc(f"incident:{iid}:summary", "incident", "lakehouse/incidents/incident_events", "all", " ".join(parts)), "hash": h}
        yield {**doc(f"incident:{iid}:technical", "incident", "lakehouse/incidents/incident_events", "engineer",
                     f"Technical timeline for incident {iid}: {timeline}"), "hash": h}


def alert_docs():
    for path in sorted(glob.glob("alerts/*.txt")):
        text = open(path).read()
        yield doc(f"alert:{os.path.basename(path)}", "alert", path, "engineer", f"Alert message {os.path.basename(path)}: {text}")


def check_docs():
    rows = read_table("quality/check_results")
    if not rows:
        return
    failed = [r for r in rows if not r["passed"]]
    names = Counter(f"{r['stage']}.{r['check_name']}" for r in failed)
    summary = (f"Quality checks so far: {len(rows)} recorded, {len(failed)} failed, pass rate "
               f"{100 * (len(rows) - len(failed)) / len(rows):.1f} percent. "
               f"Failed checks by name: {dict(names) if names else 'none'}.")
    yield doc("checks:summary", "checks", "lakehouse/quality/check_results", "all", summary)
    by_run = {}
    for r in failed:
        by_run.setdefault(r["run_id"], []).append(r)
    for run_id, rs in by_run.items():
        text = f"Quality check failure in pipeline run {run_id}: " + "; ".join(
            f"{r['stage']}.{r['check_name']} FAILED ({r['detail']}) at {r['checked_at'][:19]}" for r in rs)
        yield doc(f"check:{run_id}", "checks", "lakehouse/quality/check_results", "engineer", text)


def dlq_docs():
    dlq, quar = read_table("dlq/orders"), read_table("quarantine/orders")
    parts = []
    if dlq is not None:
        reasons = Counter(e for r in dlq for e in r["errors"].split(";"))
        parts.append(f"The dead letter queue holds {len(dlq)} records rejected by the data contract. Top reasons: "
                     f"{dict(reasons.most_common(5)) if reasons else 'none'}.")
    if quar is not None:
        parts.append(f"The quarantine table holds {len(quar)} orders isolated because their amounts failed the quality check; "
                     f"they are kept for inspection, never deleted.")
    if parts:
        yield doc("dlq:summary", "dlq", "lakehouse/dlq + lakehouse/quarantine", "engineer", " ".join(parts))


def contract_docs():
    try:
        c = yaml.safe_load(open("contracts/orders.yaml"))
    except Exception:
        return
    rules = []
    for name, r in c["fields"].items():
        extra = (f", minimum {r['min']}" if "min" in r else "") + (f", allowed values {r['allowed']}" if "allowed" in r else "")
        rules.append(f"{name} ({r['type']}{', required' if r.get('required') else ''}{extra})")
    yield doc("contract:orders", "contract", "contracts/orders.yaml", "all",
              f"Data contract '{c['name']}' version {c['version']}, owner {c['owner']}. Fields: " + "; ".join(rules) + ".")


def runbook_docs():
    try:
        text = open("docs/runbook.md").read()
    except Exception:
        return
    for block in re.split(r"(?m)^## ", text)[1:]:
        title, _, body = block.partition("\n")
        m = re.search(r"<!--\s*access:\s*(\w+)\s*-->", body)
        access = m.group(1) if m else "all"
        body = re.sub(r"<!--.*?-->", "", body).strip()
        slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
        pieces, cur = [], ""
        for para in body.split("\n\n"):                      # keep chunks under ~1200 characters
            if cur and len(cur) + len(para) > 1200:
                pieces.append(cur)
                cur = ""
            cur += ("\n\n" if cur else "") + para
        pieces.append(cur)
        for i, piece in enumerate(pieces):
            yield doc(f"runbook:{slug}" + (f"#{i + 1}" if len(pieces) > 1 else ""), "runbook", "docs/runbook.md",
                      access, f"{title.strip()}. {piece}")


def build_documents():
    docs = []
    for gen in (incident_docs, alert_docs, check_docs, dlq_docs, contract_docs, runbook_docs):
        docs.extend(gen())
    return docs


# ---------------------------------------------------------------- 2. quality gate before indexing
def scrub(text):
    return re.sub(r"[\w.+-]+@[\w-]+\.[\w.]+", lambda m: m.group(0) if m.group(0) in ALLOWED_EMAILS else "[email]", text)


def quality_gate(docs):
    ok, rejected, seen = [], [], set()
    for d in docs:
        reason = None
        if not 40 <= len(d["text"]) <= 4000:
            reason = f"bad_length:{len(d['text'])}"
        elif d["access"] not in ("all", "engineer"):
            reason = f"unknown_access:{d['access']}"
        elif sha(d["text"]) in seen:
            reason = "duplicate_content"
        if reason:
            rejected.append({**d, "reason": reason})
        else:
            seen.add(sha(d["text"]))
            ok.append({**d, "text": scrub(d["text"])})
    return ok, rejected


def emit_lineage(inputs, output):
    """Tell Marquez that the index is a downstream consumer of these sources (optional)."""
    try:
        from openlineage.client import OpenLineageClient
        from openlineage.client.event_v2 import Dataset, Job, Run, RunEvent, RunState
    except ImportError:
        print("  (lineage not emitted: pip install openlineage-python==1.56.0 to enable)")
        return
    try:
        client = OpenLineageClient(url=MARQUEZ)
        run = Run(runId=str(uuid.uuid4()))
        job = Job(namespace="trust-platform", name="rag_index")
        ins = [Dataset(namespace=ns, name=n) for ns, n in inputs]
        outs = [Dataset(namespace=output[0], name=output[1])]
        for state in (RunState.START, RunState.COMPLETE):
            client.emit(RunEvent(eventType=state, eventTime=datetime.now(timezone.utc).isoformat(), run=run, job=job,
                                 inputs=ins, outputs=outs, producer="https://example.com/trust-platform/rag"))
        print("  lineage sent to Marquez: job rag_index")
    except Exception as e:
        print(f"  (lineage not emitted: {type(e).__name__})")


def index():
    docs = build_documents()
    ok, rejected = quality_gate(docs)
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"chunk_id": d["doc_id"], "doc_id": d["doc_id"], "kind": d["kind"], "source": d["source"],
             "source_hash": d["hash"], "access": d["access"], "indexed_at": now, "text": d["text"]} for d in ok]
    write_deltalake(CHUNKS, pa.Table.from_pylist(rows, schema=CHUNK_SCHEMA), mode="overwrite")
    rej = [{"doc_id": d["doc_id"], "kind": d["kind"], "source": d["source"], "reason": d["reason"], "rejected_at": now}
           for d in rejected]
    write_deltalake(REJECTED, pa.Table.from_pylist(rej, schema=REJECT_SCHEMA), mode="overwrite")
    kinds = Counter(f"{d['kind']}/{d['access']}" for d in ok)
    print(f"indexed {len(ok)} chunks ({dict(kinds)}); rejected {len(rejected)} documents at the quality gate")
    for d in rejected:
        print(f"  rejected {d['doc_id']}: {d['reason']}")
    names = {"incidents/incident_events": "lakehouse", "quality/check_results": "lakehouse", "dlq/orders": "lakehouse",
             "quarantine/orders": "lakehouse"}
    inputs = [(ns, n) for n, ns in names.items() if os.path.isdir(f"{LAKE}/{n}")]
    inputs += [("files", p) for p in ("alerts", "docs/runbook.md", "contracts/orders.yaml") if os.path.exists(p)]
    emit_lineage(inputs, ("lakehouse", "rag/chunks"))


# ---------------------------------------------------------------- 3. retrieval (BM25) with governance
STOP = set("a an the of to in on at is are was were be been it this that for and or as by with from what why how did do does "
           "when which who there their i me my we you can could should would please tell about".split())


def stem(w):
    """Very small suffix stripper so that fail/failed/failing/failure and pipeline/pipelines match."""
    if len(w) > 3:
        for suf in ("ations", "ation", "ingly", "ing", "edly", "ed", "ures", "ure", "ies", "es", "ly", "s"):
            if w.endswith(suf) and len(w) - len(suf) >= 3:
                w = w[: -len(suf)] + ("y" if suf == "ies" else "")
                break
    if len(w) > 4 and w.endswith(("e", "y")):
        w = w[:-1]
    return w


def tokens(text):
    return [stem(w) for w in re.findall(r"[a-z0-9]+", text.lower()) if w not in STOP]


class BM25:
    def __init__(self, docs, k1=1.5, b=0.75):
        self.k1, self.b, self.n = k1, b, len(docs)
        self.tf = [Counter(d) for d in docs]
        self.len = [len(d) for d in docs]
        self.avg = sum(self.len) / max(self.n, 1)
        self.df = Counter(t for d in docs for t in set(d))

    def scores(self, query):
        out = []
        for tf, dl in zip(self.tf, self.len):
            s = 0.0
            for t in set(query):
                if t in tf:
                    idf = math.log(1 + (self.n - self.df[t] + 0.5) / (self.df[t] + 0.5))
                    s += idf * tf[t] * (self.k1 + 1) / (tf[t] + self.k1 * (1 - self.b + self.b * dl / self.avg))
            out.append(s)
        return out


def retrieve(question, role, k=4, allow_stale=False):
    chunks = read_table("rag/chunks")
    if not chunks:
        sys.exit("No index yet. Run:  python src/rag.py index")
    visible = [c for c in chunks if c["access"] == "all" or role == "engineer"]     # access control BEFORE search
    current = {d["doc_id"]: d["hash"] for d in build_documents()}
    for c in visible:
        c["stale"] = current.get(c["doc_id"]) != c["source_hash"]
    stale_ids = [c["doc_id"] for c in visible if c["stale"]]
    pool = visible if allow_stale else [c for c in visible if not c["stale"]]
    if not pool:
        return [], stale_ids
    bm = BM25([tokens(c["text"]) for c in pool])
    ranked = sorted(zip(bm.scores(tokens(question)), pool), key=lambda x: -x[0])
    return [{**c, "score": s} for s, c in ranked[:k] if s > 0], ([] if allow_stale else stale_ids)


# ---------------------------------------------------------------- 4. answering
def sources_block(hits):
    return "\n".join(f"  [S{i}] {h['doc_id']} | {h['source']} | version {h['source_hash']} | indexed {h['indexed_at'][:19]}"
                     + ("  ** STALE **" if h["stale"] else "") for i, h in enumerate(hits, 1))


def clip(text, n=600):
    t = " ".join(text.split())
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + " ..."


def answer_extractive(hits):
    if not hits:
        return "I don't have information about that in the sources I'm allowed to use."
    return "Based on the retrieved sources:\n" + "\n".join(f"- {clip(h['text'])} [S{i}]" for i, h in enumerate(hits, 1))


def build_prompt(question, hits):
    ctx = "\n\n".join(f"[S{i}] ({h['kind']}, {h['source']})\n{h['text']}" for i, h in enumerate(hits, 1))
    system = ("You are an incident-response assistant for a data platform. Answer ONLY from the sources below. "
              "Cite every claim with the tag of the source that contains it, for example [S1]. Copy numbers and names "
              "exactly as written. A sentence that says what happens IF something fails is not a fact that it failed. "
              "If the sources do not contain the answer, "
              "say you do not know. Be concise: at most 6 sentences.")
    return system, f"Sources:\n{ctx}\n\nQuestion: {question}"


def ask_ollama(system, user, model, host=None):
    host = host or os.environ.get("OLLAMA_HOST", "http://localhost:11434")
    body = {"model": model, "stream": False, "options": {"temperature": 0.1, "num_ctx": 4096},
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]}
    req = urllib.request.Request(f"{host}/api/chat", data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(r.read())["message"]["content"].strip()


def citation_problems(text, n):
    tags = {int(t) for t in re.findall(r"\[S(\d+)\]", text)}
    if not tags:
        return "the answer cites no sources"
    bad = sorted(t for t in tags if not 1 <= t <= n)
    return f"the answer cites unknown sources {bad}" if bad else None


def grounding_problems(text, hits):
    """Check that the numbers and snake_case names in each cited claim really appear in the source it cites."""
    problems = []
    parts = re.split(r"((?:\[S\d+\]\s*[,;]?\s*)+)", text)          # claim text, tag block, claim text, tag block ...
    for i in range(0, len(parts) - 1, 2):
        claim, tagblock = parts[i], parts[i + 1]
        ids = [int(t) for t in re.findall(r"\[S(\d+)\]", tagblock)]
        cited = " ".join(hits[n - 1]["text"].lower() for n in ids if 1 <= n <= len(hits))
        if not cited:
            continue
        items = set(re.findall(r"\b\d{2,}\b", claim)) | set(re.findall(r"\b[a-z]+(?:_[a-z0-9]+)+\b", claim.lower()))
        missing = sorted(t for t in items if t not in cited)
        if missing:
            problems.append(f"{', '.join(missing)} not found in the cited source {tagblock.strip()}")
    return problems


def ask(question, role, llm, model, allow_stale):
    hits, stale_ids = retrieve(question, role, allow_stale=allow_stale)
    print(f"\nQuestion: {question}   (role: {role})")
    if role == "analyst":
        print("(Analyst role: technical sources are hidden from this answer.)")
    if stale_ids:
        print(f"NOTE: {len(stale_ids)} source(s) changed since indexing and were excluded: {', '.join(stale_ids[:4])}"
              f"{' ...' if len(stale_ids) > 4 else ''}\n      Refresh with:  python src/rag.py index")
    if llm == "ollama" and hits:
        system, user = build_prompt(question, hits)
        try:
            print("\n(asking the local model; this can take a minute on CPU ...)", flush=True)
            started = time.time()
            text = ask_ollama(system, user, model)
            problem = citation_problems(text, len(hits))
            ground = grounding_problems(text, hits)
            print(f"\nAnswer ({time.time() - started:.0f}s, model {model}):\n" + text
                  + (f"\n\nWARNING: {problem}." if problem else "")
                  + "".join(f"\n\nCHECK: {g}. Verify this claim against the sources." for g in ground))
        except Exception as e:
            print(f"\n(LLM unavailable: {type(e).__name__}. Showing retrieved sources instead.)")
            print("\n" + answer_extractive(hits))
    else:
        print("\n" + answer_extractive(hits))
    if hits:
        print("\nSources:\n" + sources_block(hits))


# ---------------------------------------------------------------- 5. evaluation
EVAL = [
    ("Why did the pipeline fail?", ["amount_in_range"]),
    ("Which pipelines were paused during the incident?", ["orders_pipeline", "revenue_report"]),
    ("How long did recovery take?", ["recovered automatically"]),
    ("What does the amount_in_range check verify?", ["10000"]),
    ("What should I do when records land in the dead letter queue?", ["replay"]),
    ("Who owns the orders data?", ["data-team@example.com"]),
    ("What is the Bronze layer?", ["raw"]),
    ("What happens to the bad rows?", ["quarantine"]),
]


ANSWER_KEYS = {          # a generated answer must mention at least one of these facts
    "Why did the pipeline fail?": ["amount_in_range", "amount in range", "10000", "500"],
    "Which pipelines were paused during the incident?": ["orders_pipeline", "revenue_report"],
    "How long did recovery take?": ["seconds"],
    "What does the amount_in_range check verify?": ["10000"],
    "What should I do when records land in the dead letter queue?": ["replay"],
    "Who owns the orders data?": ["data-team@example.com"],
    "What is the Bronze layer?": ["raw"],
    "What happens to the bad rows?": ["quarantine"],
}


def evaluate(llm="none", model="llama3.2:1b"):
    hit_count, leaks, total, fact_ok, cite_ok, grounded_ok, secs = 0, 0, 0, 0, 0, 0, []
    for q, keywords in EVAL:
        hits, _ = retrieve(q, "engineer", k=3, allow_stale=True)
        text = " ".join(h["text"].lower() for h in hits)
        ok = all(k.lower() in text for k in keywords)
        hit_count += ok
        print(f"  {'HIT ' if ok else 'MISS'}  {q}   -> {[h['doc_id'] for h in hits]}")
        a_hits, _ = retrieve(q, "analyst", k=3, allow_stale=True)
        total += len(a_hits)
        leaks += sum(1 for h in a_hits if h["access"] != "all")
        if llm == "ollama":
            hits4, _ = retrieve(q, "engineer", allow_stale=True)
            system, user = build_prompt(q, hits4)
            t0 = time.time()
            try:
                answer = ask_ollama(system, user, model)
            except Exception as e:
                print(f"        model error: {type(e).__name__}")
                continue
            secs.append(time.time() - t0)
            fact = any(k.lower() in answer.lower() for k in ANSWER_KEYS[q])
            cites = citation_problems(answer, len(hits4)) is None
            fact_ok += fact
            cite_ok += cites
            grounded = not grounding_problems(answer, hits4)
            grounded_ok += grounded
            print(f"        answer: expected fact {'YES' if fact else 'NO '} | valid citations {'YES' if cites else 'NO '} | claims supported {'YES' if grounded else 'NO '} | {secs[-1]:.0f}s")
    print(f"\nretrieval hit rate (top 3, engineer): {hit_count}/{len(EVAL)}")
    print(f"access control: {leaks} restricted chunks leaked to the analyst role in {total} retrieved chunks")
    if llm == "ollama" and secs:
        print(f"generated answers ({model}): {fact_ok}/{len(secs)} mention the expected fact, "
              f"{cite_ok}/{len(secs)} cite valid sources, {grounded_ok}/{len(secs)} have all numbers and names supported by the cited source, average {sum(secs) / len(secs):.0f}s per answer")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("index")
    e = sub.add_parser("eval")
    e.add_argument("--llm", choices=["none", "ollama"], default="none")
    e.add_argument("--model", default="llama3.2:1b")
    a = sub.add_parser("ask")
    a.add_argument("question")
    a.add_argument("--role", choices=["engineer", "analyst"], default="engineer")
    a.add_argument("--llm", choices=["none", "ollama"], default="none")
    a.add_argument("--model", default="llama3.2:1b")
    a.add_argument("--allow-stale", action="store_true")
    args = ap.parse_args()
    if args.cmd == "index":
        index()
    elif args.cmd == "eval":
        evaluate(args.llm, args.model)
    else:
        ask(args.question, args.role, args.llm, args.model, args.allow_stale)
