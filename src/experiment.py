"""With-vs-without experiment: the SAME bad batch, once through a naive pipeline (no checks, no controller)
and once through the platform. The naive copy lives in lakehouse_naive/, so the real lake is never touched.

  python src/experiment.py setup      copy clean Bronze to lakehouse_naive and build its Silver/Gold (no checks)
  python src/experiment.py fail       push the 500-order bad batch through the naive pipeline
  python src/experiment.py stopwatch  time your own manual response
  python src/experiment.py fix        the manual fix: remove the bad rows and re-run the naive pipeline
  python src/experiment.py report     write evidence/comparison.json (shown in the dashboard)
"""
import json, os, shutil, sys, time
from datetime import datetime, timezone

REAL, NAIVE = "lakehouse", "lakehouse_naive"
os.environ["LAKE"] = NAIVE                      # the pipeline code reads this when it is imported
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

import pipeline
from ingest import BRONZE_SCHEMA

EVIDENCE = "evidence"
os.makedirs(EVIDENCE, exist_ok=True)


def naive_run():
    """The same transformations as the real pipeline, but nothing checks the data before publishing."""
    for step in (pipeline.silver_build, pipeline.silver_publish, pipeline.gold_build, pipeline.gold_publish):
        step()


def gold_revenue():
    g = DeltaTable(f"{NAIVE}/gold/daily_city_sales").to_pyarrow_table().to_pylist()
    return sum(r["revenue"] for r in g)


def save(name, data):
    json.dump(data, open(f"{EVIDENCE}/{name}.json", "w"), indent=2)


def load(name):
    return json.load(open(f"{EVIDENCE}/{name}.json"))


def setup():
    shutil.rmtree(NAIVE, ignore_errors=True)
    os.makedirs(f"{NAIVE}/bronze")
    shutil.copytree(f"{REAL}/bronze/orders", f"{NAIVE}/bronze/orders")
    naive_run()
    base = gold_revenue()
    save("naive_baseline", {"gold_revenue": base})
    print(f"\nnaive lake ready. Correct Gold revenue = {base:,.0f}")


def fail():
    base = load("naive_baseline")["gold_revenue"]
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"order_id": 9_000_000_000 + i, "customer_id": 1, "restaurant_id": 1, "city": "Pune",
             "amount": 9999999.0, "status": "delivered", "customer_email": "bug@example.com",
             "created_at": now, "_ingested_at": now, "_contract_version": 1} for i in range(500)]
    write_deltalake(f"{NAIVE}/bronze/orders", pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA), mode="append")
    t0 = time.time()
    naive_run()
    after = gold_revenue()
    silver = DeltaTable(f"{NAIVE}/silver/orders").to_pyarrow_table(columns=["amount"]).column("amount").to_pylist()
    bad = sum(1 for a in silver if a is not None and (a < 0 or a > pipeline.MAX_AMOUNT))
    result = {"bad_orders_in_silver_and_gold": bad, "gold_revenue_before": base, "gold_revenue_after": after,
              "inflation_factor": after / base, "pipeline_status": "SUCCESS (nothing checked the data)",
              "failed_at": now}
    save("naive_fail", result)
    print(f"\npipeline finished GREEN in {time.time() - t0:.0f}s, but Gold revenue went from {base:,.0f} to {after:,.0f} "
          f"(x{after / base:.1f}). {bad} bad orders reached Silver and Gold, and nothing raised an alarm.")


def stopwatch():
    print("Pretend you are the on-call engineer. The CFO says: 'the revenue number looks wrong'.")
    print("Work in a separate window using any tools you like (Airflow, Python, SQL). Press Enter at each milestone.\n")
    marks = []
    for label in ["START investigating", "FOUND THE ROOT CAUSE (which data is wrong and why)",
                  "KNOW WHICH TABLES/REPORTS ARE AFFECTED",
                  "bad data REMOVED (you may use: python src/experiment.py fix)",
                  "pipeline RE-RUN and numbers VERIFIED"]:
        input(f"Press Enter when you: {label} ... ")
        marks.append(time.time())
    names = ["find_root_cause_s", "find_affected_s", "fix_s", "verify_s"]
    res = {n: round(marks[i + 1] - marks[i], 1) for i, n in enumerate(names)}
    res["total_s"] = round(marks[-1] - marks[0], 1)
    save("manual_stopwatch", res)
    print(f"\nrecorded: {res}")


def fix():
    DeltaTable(f"{NAIVE}/bronze/orders").delete(f"amount > {pipeline.MAX_AMOUNT} OR amount < 0")
    naive_run()
    print(f"\nfixed. Gold revenue is now {gold_revenue():,.0f}")


def report():
    fail_res = load("naive_fail")
    try:
        man = load("manual_stopwatch")
    except FileNotFoundError:
        man = None
    ev = DeltaTable(f"{REAL}/incidents/incident_events").to_pyarrow_table().to_pylist()
    rec = sorted([e for e in ev if e["event"] == "RECOVERED"], key=lambda e: e["ts"])
    if not rec:
        sys.exit("No recovered incident found in the real lake. Run the controller demo first.")
    m = json.loads(rec[-1]["detail"])
    silver = DeltaTable(f"{REAL}/silver/orders").to_pyarrow_table(columns=["amount"]).column("amount").to_pylist()
    bad_real = sum(1 for a in silver if a is not None and (a < 0 or a > pipeline.MAX_AMOUNT))
    fmt_t = lambda s: f"{s:.0f} s" if s < 120 else f"{s / 60:.1f} min"
    comp = {
        "WITHOUT the platform": {
            "Bad orders that reached Silver and Gold": str(fail_res["bad_orders_in_silver_and_gold"]),
            "Gold revenue after the failure": f"INR {fail_res['gold_revenue_after']:,.0f} (x{fail_res['inflation_factor']:.1f} the true value)",
            "Detected by": "Nobody: the pipeline finished green",
            "Time to find the cause": (fmt_t(man["find_root_cause_s"]) + " (manual, best case)") if man else "not measured",
            "Time to find what is affected": (fmt_t(man["find_affected_s"]) + " (manual, best case)") if man else "not measured",
            "How long the business saw wrong numbers": (f"at least {fmt_t(man['total_s'])}, plus however long it took someone to notice"
                                                       if man else "not measured"),
            "Time until the data was correct again": (f"{fmt_t(man['total_s'])} after the problem was noticed" if man else "not measured"),
            "Human steps needed": "5 (investigate, locate, assess impact, fix, re-run and verify)",
        },
        "WITH the platform": {
            "Bad orders that reached Silver and Gold": str(bad_real),
            "Gold revenue after the failure": "unchanged: the bad batch was blocked before publishing",
            "Detected by": "Quality gate, automatically",
            "Time to find the cause": f"{m['detect_s']:.1f} s (named in the alert)",
            "Time to find what is affected": f"{m['contain_s']:.1f} s (lineage blast radius, affected pipelines paused)",
            "How long the business saw wrong numbers": "0 s: the bad batch never reached Gold",
            "Time until the data was correct again": f"{fmt_t(m['recover_s'])}, automatic (quarantine + re-processing all orders)",
            "Human steps needed": "0",
        },
    }
    save("comparison", comp)
    note = ("Manual times come from one run by the builder who already knew the failure, so they are a best case (lower bound)."
            if man else "Manual times not measured yet: run the stopwatch step.")
    for side, rows in comp.items():
        print(f"\n== {side} ==")
        for k, v in rows.items():
            print(f"  {k}: {v}")
    print(f"\nNote: {note}")


if __name__ == "__main__":
    cmds = {"setup": setup, "fail": fail, "stopwatch": stopwatch, "fix": fix, "report": report}
    if len(sys.argv) != 2 or sys.argv[1] not in cmds:
        sys.exit(__doc__)
    cmds[sys.argv[1]]()
