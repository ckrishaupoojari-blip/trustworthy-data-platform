"""Self-healing controller.
Watches the orders pipeline. When a run fails it:
  1. finds the cause (which quality check failed),
  2. asks Marquez which jobs/datasets sit DOWNSTREAM (the blast radius),
  3. pauses only the affected Airflow DAGs (unrelated ones keep running),
  4. alerts the owner,
  5. rolls Bronze back to the last known-good version (Delta time travel),
  6. re-runs the pipeline, and resumes everything when it succeeds,
  7. records every step and the timings in lakehouse/incidents/incident_events.
Usage: python src/controller.py [--interval 5] [--no-recover] [--since-minutes N]
"""
import argparse, base64, http.client, json, os, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc
import yaml
from deltalake import DeltaTable, write_deltalake

from pipeline import MAX_AMOUNT

AIRFLOW = os.environ.get("AIRFLOW_URL", "http://localhost:8080")
MARQUEZ = os.environ.get("MARQUEZ_URL", "http://localhost:5000")
AUTH = (os.environ.get("AIRFLOW_USER", "airflow"), os.environ.get("AIRFLOW_PASSWORD", "airflow"))
LAKE = os.environ.get("LAKE", "lakehouse")
WATCH_DAG = "orders_pipeline"
JOB_NAMESPACE = "trust-platform"      # where Airflow reports jobs
DATA_NAMESPACE = "lakehouse"          # where our datasets live
STAGE_DATASET = {"silver": "staging/silver_orders", "gold": "staging/gold_daily_city_sales"}

BRONZE = f"{LAKE}/bronze/orders"
CHECKS = f"{LAKE}/quality/check_results"
EVENTS = f"{LAKE}/incidents/incident_events"
STATE = f"{LAKE}/state"
QUARANTINE = f"{LAKE}/quarantine/orders"
# how to isolate the bad rows behind a failed check: (SQL predicate for the delete, row filter for the copy)
BAD_ROWS = {
    "amount_in_range": (f"amount < 0 OR amount > {MAX_AMOUNT}",
                        lambda t: pc.or_(pc.less(t["amount"], 0), pc.greater(t["amount"], MAX_AMOUNT))),
}
EVENT_SCHEMA = pa.schema([("incident_id", pa.string()), ("ts", pa.string()),
                          ("event", pa.string()), ("detail", pa.string())])


def now():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.isoformat()


def parse(ts):
    return datetime.fromisoformat(ts)


def call(method, url, body=None, auth=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if auth:
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def af(method, path, body=None):
    """Call the Airflow API. Reads and pauses are retried, because Airflow can be slow when the laptop is busy."""
    attempts = 3 if method in ("GET", "PATCH") else 1
    for i in range(attempts):
        try:
            return call(method, AIRFLOW + path, body, AUTH, timeout=60)
        except (OSError, http.client.HTTPException):
            if i == attempts - 1:
                raise
            time.sleep(3)


def q(s):
    return urllib.parse.quote(s, safe="")


# ---------------- recording ----------------
def record(incident_id, event, detail=""):
    row = {"incident_id": incident_id, "ts": iso(now()), "event": event, "detail": str(detail)}
    write_deltalake(EVENTS, pa.Table.from_pylist([row], schema=EVENT_SCHEMA), mode="append")
    print(f"  [{row['ts'][11:19]}] {event}: {detail}")


def load_handled():
    try:
        return set(json.load(open(f"{STATE}/controller_handled.json")))
    except Exception:
        return set()


def save_handled(handled):
    os.makedirs(STATE, exist_ok=True)
    json.dump(sorted(handled), open(f"{STATE}/controller_handled.json", "w"))


# ---------------- detection ----------------
def find_failed_run(since, handled):
    runs = af("GET", f"/api/v1/dags/{WATCH_DAG}/dagRuns?order_by=-start_date&limit=10")["dag_runs"]
    for r in reversed(runs):
        if (r["state"] == "failed" and r["dag_run_id"] not in handled
                and r.get("start_date") and parse(r["start_date"]) >= since):
            return r
    return None


def failed_checks_for(run_id):
    try:
        rows = DeltaTable(CHECKS).to_pyarrow_table().to_pylist()
    except Exception:
        return []
    return [r for r in rows if r["run_id"] == run_id and not r["passed"]]


# ---------------- blast radius (Marquez lineage) ----------------
def downstream(start_ids):
    """Everything reachable by following lineage edges forward from the start nodes."""
    nodes = {}
    for sid in start_ids:
        g = call("GET", f"{MARQUEZ}/api/v1/lineage?nodeId={q(sid)}&depth=20")["graph"]
        for n in g:
            nodes[n["id"]] = n
    seen, queue = set(), list(start_ids)
    while queue:
        cur = queue.pop(0)
        if cur in seen:
            continue
        seen.add(cur)
        for e in nodes.get(cur, {}).get("outEdges", []):
            queue.append(e["destination"])
    jobs = sorted(i.split(":", 2)[2] for i in seen if i.startswith("job:"))
    datasets = sorted(i.split(":", 2)[2] for i in seen if i.startswith("dataset:"))
    return jobs, datasets


# ---------------- alerts ----------------
def send_alert(incident_id, owner, text):
    os.makedirs("alerts", exist_ok=True)
    path = f"alerts/{incident_id}.txt"
    with open(path, "a") as f:
        f.write(f"To: {owner}\n{text}\n\n")
    hook = os.environ.get("ALERT_WEBHOOK_URL")
    if hook:
        try:
            call("POST", hook, {"text": f"To: {owner}\n{text}"})
        except Exception as e:
            print(f"  (webhook failed: {e})")
    return path


def wait_for_run(run_id, timeout=900):
    end = time.time() + timeout
    while time.time() < end:
        state = af("GET", f"/api/v1/dags/{WATCH_DAG}/dagRuns/{q(run_id)}")["state"]
        if state in ("success", "failed"):
            return state
        time.sleep(3)
    return "timeout"


# ---------------- the incident workflow ----------------
def process_incident(run, owner, recover=True):
    incident = "INC-" + now().strftime("%Y%m%d-%H%M%S")
    run_id = run["dag_run_id"]
    detected = now()
    print(f"\n=== {incident}: pipeline run failed ({run_id}) ===")

    tis = af("GET", f"/api/v1/dags/{WATCH_DAG}/dagRuns/{q(run_id)}/taskInstances")["task_instances"]
    failed_tasks = [t["task_id"] for t in tis if t["state"] == "failed"]
    checks = failed_checks_for(run_id)
    if checks:
        cause = "; ".join(f"{c['stage']}.{c['check_name']}: {c['detail']}" for c in checks)
        occurred = min(parse(c["checked_at"]) for c in checks)
        starts = [f"dataset:{DATA_NAMESPACE}:{STAGE_DATASET[s]}"
                  for s in sorted({c["stage"] for c in checks}) if s in STAGE_DATASET]
    else:
        cause = f"task(s) crashed: {', '.join(failed_tasks) or 'unknown'}"
        ends = [parse(t["end_date"]) for t in tis if t["state"] == "failed" and t.get("end_date")]
        occurred = min(ends) if ends else detected
        starts = [f"job:{JOB_NAMESPACE}:{WATCH_DAG}.{t}" for t in failed_tasks]
    detect_s = max((detected - occurred).total_seconds(), 0)
    record(incident, "DETECTED", f"{cause} (run {run_id}); detected {detect_s:.1f}s after the failing check")

    # blast radius from Marquez (fallback: just the watched pipeline)
    try:
        jobs, datasets = downstream(starts)
        affected_dags = sorted({j.split(".")[0] for j in jobs if "." in j} | {WATCH_DAG})
        record(incident, "BLAST_RADIUS", f"datasets={datasets}; jobs={jobs}")
    except Exception as e:
        jobs, datasets, affected_dags = [], [], [WATCH_DAG]
        record(incident, "BLAST_RADIUS", f"Marquez unavailable ({e}); assuming only {WATCH_DAG}")

    # containment: pause only the affected DAGs
    all_dags = af("GET", "/api/v1/dags?limit=100")["dags"]
    known = {d["dag_id"]: d for d in all_dags}
    paused_by_us = []
    for dag in affected_dags:
        if dag in known and not known[dag]["is_paused"]:
            af("PATCH", f"/api/v1/dags/{dag}", {"is_paused": True})
            paused_by_us.append(dag)
    left_running = sorted(d for d, v in known.items() if not v["is_paused"] and d not in affected_dags)
    contain_s = (now() - detected).total_seconds()
    record(incident, "PAUSED", f"paused={paused_by_us}; still running={left_running}; contained in {contain_s:.1f}s")

    send_alert(incident, owner,
               f"[{incident}] DATA INCIDENT\nCause: {cause}\n"
               f"Affected datasets: {', '.join(datasets) or 'n/a'}\nAffected jobs: {', '.join(jobs) or 'n/a'}\n"
               f"Paused pipelines: {', '.join(paused_by_us) or 'none'}\nStill running: {', '.join(left_running) or 'none'}")
    record(incident, "ALERT_SENT", f"to {owner}")

    if not recover:
        record(incident, "WAITING_FOR_HUMAN", "auto-recovery disabled (--no-recover)")
        return

    # recovery for data-quality failures: move ONLY the bad rows into quarantine, so good orders that
    # arrived in the meantime are kept. If we cannot isolate the bad rows, roll Bronze back instead.
    if checks:
        preds = [BAD_ROWS.get(c["check_name"]) for c in checks]
        if all(preds):
            table = DeltaTable(BRONZE)
            data = table.to_pyarrow_table()
            mask = None
            for _, row_filter in preds:
                m = row_filter(data)
                mask = m if mask is None else pc.or_(mask, m)
            bad = data.filter(mask)
            if bad.num_rows:
                stamped = (bad.append_column("_quarantined_at", pa.array([iso(now())] * bad.num_rows))
                              .append_column("_incident", pa.array([incident] * bad.num_rows)))
                write_deltalake(QUARANTINE, stamped, mode="append")
                table.delete(" OR ".join(f"({sql})" for sql, _ in preds))
            record(incident, "QUARANTINED",
                   f"{bad.num_rows} bad rows moved from Bronze to quarantine; all other rows kept ({data.num_rows - bad.num_rows} in Bronze)")
        else:
            try:
                good = json.load(open(f"{STATE}/last_good_bronze_version.json"))["version"]
                table = DeltaTable(BRONZE)
                current = table.version()
                if current != good:
                    table.restore(good)
                    record(incident, "ROLLED_BACK", f"Bronze restored from version {current} to last good version {good}")
                else:
                    record(incident, "ROLLED_BACK", f"Bronze already at last good version {good}; nothing to undo")
            except FileNotFoundError:
                record(incident, "ROLLBACK_SKIPPED", "no last_good_bronze_version.json (run the pipeline once successfully first)")
    af("PATCH", f"/api/v1/dags/{WATCH_DAG}", {"is_paused": False})
    rerun = af("POST", f"/api/v1/dags/{WATCH_DAG}/dagRuns", {"conf": {"triggered_by": "controller", "incident": incident}})
    handled = load_handled()
    handled.add(rerun["dag_run_id"])
    save_handled(handled)
    record(incident, "RERUN_STARTED", rerun["dag_run_id"])
    state = wait_for_run(rerun["dag_run_id"])
    if state == "success":
        for dag in paused_by_us:
            af("PATCH", f"/api/v1/dags/{dag}", {"is_paused": False})
        recover_s = (now() - detected).total_seconds()
        record(incident, "RECOVERED", json.dumps({"detect_s": round(detect_s, 1), "contain_s": round(contain_s, 1),
                                                  "recover_s": round(recover_s, 1), "resumed": paused_by_us}))
        send_alert(incident, owner, f"[{incident}] RESOLVED automatically in {recover_s:.0f}s. "
                                    f"Bronze rolled back, pipeline re-ran successfully, paused pipelines resumed.")
    else:
        af("PATCH", f"/api/v1/dags/{WATCH_DAG}", {"is_paused": True})
        record(incident, "RECOVERY_FAILED", f"re-run ended as '{state}'; pipelines stay paused - human needed")
        send_alert(incident, owner, f"[{incident}] AUTOMATIC RECOVERY FAILED (re-run: {state}). Pipelines remain paused.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=int, default=5)
    ap.add_argument("--no-recover", action="store_true", help="contain and alert only; do not roll back or re-run")
    ap.add_argument("--since-minutes", type=int, help="also handle failed runs from the last N minutes")
    args = ap.parse_args()
    owner = yaml.safe_load(open("contracts/orders.yaml")).get("owner", "data-team@example.com")
    since = now() - timedelta(minutes=args.since_minutes) if args.since_minutes else now()
    handled = load_handled()
    print(f"controller watching '{WATCH_DAG}' every {args.interval}s "
          f"({'contain only' if args.no_recover else 'auto-recover'}). Ctrl+C to stop.")
    while True:
        try:
            run = find_failed_run(since, handled)
            if run:
                handled.add(run["dag_run_id"])
                save_handled(handled)
                process_incident(run, owner, recover=not args.no_recover)
        except Exception as e:      # never let a hiccup kill the controller
            print(f"  (controller hiccup: {type(e).__name__}: {e}. Still running, retrying in {args.interval}s)")
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
