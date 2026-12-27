"""Silver + Gold layers with write-audit-publish.
build  -> writes a STAGING table
audit  -> runs quality checks on the staging table (raises if any fail)
publish-> copies staging to the real table (only reached if the audit passed)
Usage (outside Airflow):  python src/pipeline.py all
"""
import json, os, sys
from datetime import datetime, timezone

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

LAKE = os.environ.get("LAKE", "lakehouse")
BRONZE = f"{LAKE}/bronze/orders"
SILVER_STG = f"{LAKE}/staging/silver_orders"
SILVER = f"{LAKE}/silver/orders"
GOLD_STG = f"{LAKE}/staging/gold_daily_city_sales"
GOLD = f"{LAKE}/gold/daily_city_sales"
CHECKS = f"{LAKE}/quality/check_results"
STATE = f"{LAKE}/state"

MAX_AMOUNT = 10000          # business sanity limit for one order
ALLOWED_STATUS = ("placed", "delivered", "cancelled")


class QualityCheckFailed(Exception):
    pass


def _query(sql, **tables):
    con = duckdb.connect()
    for name, tbl in tables.items():
        con.register(name, tbl)
    return con.sql(sql).to_arrow_table()


def _read(path):
    return DeltaTable(path).to_pyarrow_table()


def _save_state(name, data):
    os.makedirs(STATE, exist_ok=True)
    with open(f"{STATE}/{name}.json", "w") as f:
        json.dump(data, f)


def _load_state(name):
    with open(f"{STATE}/{name}.json") as f:
        return json.load(f)


def _exists(path):
    try:
        DeltaTable(path)
        return True
    except Exception:
        return False


def _log_checks(run_id, stage, results):
    ts = datetime.now(timezone.utc).isoformat()
    rows = [{"run_id": str(run_id), "checked_at": ts, "stage": stage, "check_name": n,
             "passed": bool(ok), "detail": str(d)} for n, ok, d in results]
    schema = pa.schema([("run_id", pa.string()), ("checked_at", pa.string()), ("stage", pa.string()),
                        ("check_name", pa.string()), ("passed", pa.bool_()), ("detail", pa.string())])
    write_deltalake(CHECKS, pa.Table.from_pylist(rows, schema=schema), mode="append")


def _finish_audit(run_id, stage, results):
    _log_checks(run_id, stage, results)
    for name, ok, detail in results:
        print(f"  [{'PASS' if ok else 'FAIL'}] {stage}.{name}: {detail}")
    failed = [n for n, ok, _ in results if not ok]
    if failed:
        raise QualityCheckFailed(f"{stage} audit failed: {', '.join(failed)}. Nothing was published.")


# ---------------- SILVER ----------------
def silver_build(**_):
    dt = DeltaTable(BRONZE)
    bronze_version = dt.version()
    out = _query("""
        SELECT order_id, customer_id, restaurant_id,
               upper(left(trim(city), 1)) || lower(substr(trim(city), 2)) AS city,
               round(amount, 2) AS amount,
               lower(trim(status)) AS status,
               lower(trim(customer_email)) AS customer_email,
               CAST(CAST(created_at AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP) AS created_at,
               CAST(CAST(created_at AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS DATE) AS order_date
        FROM bronze
        QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY _ingested_at DESC) = 1
    """, bronze=dt.to_pyarrow_table())
    write_deltalake(SILVER_STG, out, mode="overwrite")
    _save_state("staging_bronze_version", {"version": bronze_version})
    print(f"silver_build: {out.num_rows} rows written to staging (from Bronze version {bronze_version})")


def silver_audit(run_id="manual", **_):
    stg = _read(SILVER_STG)
    q = lambda sql: _query(sql, s=stg).to_pylist()[0]
    r = q(f"""SELECT count(*) AS n,
                     count(*) - count(DISTINCT order_id) AS dup_ids,
                     count(*) FILTER (WHERE order_id IS NULL OR amount IS NULL OR created_at IS NULL) AS null_keys,
                     count(*) FILTER (WHERE amount < 0 OR amount > {MAX_AMOUNT}) AS bad_amounts,
                     count(*) FILTER (WHERE status NOT IN {ALLOWED_STATUS}) AS bad_status
              FROM s""")
    results = [
        ("has_rows", r["n"] > 0, f"{r['n']} rows"),
        ("unique_order_id", r["dup_ids"] == 0, f"{r['dup_ids']} duplicate ids"),
        ("no_null_keys", r["null_keys"] == 0, f"{r['null_keys']} rows with null keys"),
        ("amount_in_range", r["bad_amounts"] == 0, f"{r['bad_amounts']} amounts outside 0-{MAX_AMOUNT}"),
        ("valid_status", r["bad_status"] == 0, f"{r['bad_status']} unknown statuses"),
    ]
    if _exists(SILVER):
        prev = DeltaTable(SILVER).to_pyarrow_table(columns=["order_id"]).num_rows
        results.append(("row_count_not_dropping", r["n"] >= 0.9 * prev, f"{r['n']} vs published {prev}"))
    _finish_audit(run_id, "silver", results)


def silver_publish(**_):
    write_deltalake(SILVER, _read(SILVER_STG), mode="overwrite")
    good = _load_state("staging_bronze_version")["version"]
    _save_state("last_good_bronze_version",
                {"version": good, "published_at": datetime.now(timezone.utc).isoformat()})
    print(f"silver_publish: Silver updated (last good Bronze version = {good})")


# ---------------- GOLD ----------------
def gold_build(**_):
    out = _query("""
        SELECT order_date, city,
               count(*) AS orders,
               count(*) FILTER (WHERE status = 'delivered') AS delivered_orders,
               count(*) FILTER (WHERE status = 'cancelled') AS cancelled_orders,
               round(coalesce(sum(amount) FILTER (WHERE status = 'delivered'), 0), 2) AS revenue,
               round(avg(amount), 2) AS avg_order_value
        FROM silver
        GROUP BY order_date, city
        ORDER BY order_date, city
    """, silver=_read(SILVER))
    write_deltalake(GOLD_STG, out, mode="overwrite")
    print(f"gold_build: {out.num_rows} rows written to staging")


def gold_audit(run_id="manual", **_):
    g = _read(GOLD_STG)
    silver_rows = DeltaTable(SILVER).to_pyarrow_table(columns=["order_id"]).num_rows
    r = _query("""SELECT count(*) AS n, coalesce(sum(orders), 0) AS total_orders,
                         count(*) FILTER (WHERE revenue < 0) AS neg_rev,
                         count(*) FILTER (WHERE city IS NULL OR order_date IS NULL) AS null_dims
                  FROM g""", g=g).to_pylist()[0]
    results = [
        ("has_rows", r["n"] > 0, f"{r['n']} rows"),
        ("reconciles_with_silver", r["total_orders"] == silver_rows,
         f"gold orders {r['total_orders']} vs silver rows {silver_rows}"),
        ("revenue_not_negative", r["neg_rev"] == 0, f"{r['neg_rev']} negative revenue rows"),
        ("no_null_dimensions", r["null_dims"] == 0, f"{r['null_dims']} rows with null date/city"),
    ]
    _finish_audit(run_id, "gold", results)


def gold_publish(**_):
    write_deltalake(GOLD, _read(GOLD_STG), mode="overwrite")
    print("gold_publish: Gold updated")


if __name__ == "__main__":
    if sys.argv[1:] != ["all"]:
        sys.exit("usage: python src/pipeline.py all")
    for step in (silver_build, silver_audit, silver_publish, gold_build, gold_audit, gold_publish):
        print(f"-> {step.__name__}")
        step()
    print("DONE")
