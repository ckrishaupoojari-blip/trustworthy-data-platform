"""Creates a synthetic lakehouse (Bronze, Silver, Gold and quality results) so that a fresh clone has data to work with.
No Docker is needed for this step.
Usage: python src/bootstrap_data.py [--rows 200000] [--force]
"""
import argparse, os, random, shutil, sys
from datetime import datetime, timedelta, timezone

import pyarrow as pa
from deltalake import write_deltalake

import pipeline
from ingest import BRONZE_SCHEMA

CITIES = ["Mumbai", "Pune", "Delhi", "Bengaluru", "Chennai"]
STATUSES = ["placed", "delivered", "cancelled"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=200000)
    ap.add_argument("--force", action="store_true", help="delete any existing lakehouse data first")
    args = ap.parse_args()
    if os.path.exists(pipeline.BRONZE) and not args.force:
        sys.exit(f"{pipeline.BRONZE} already exists. Use --force to delete the existing data and rebuild it.")
    if args.force:
        for d in ("bronze", "silver", "gold", "staging", "quality", "state", "dlq", "quarantine", "incidents", "rag"):
            shutil.rmtree(f"{pipeline.LAKE}/{d}", ignore_errors=True)

    random.seed(42)
    now = datetime.now(timezone.utc)
    ingested = now.isoformat()
    batch = 50000
    for start in range(0, args.rows, batch):
        n = min(batch, args.rows - start)
        cols = {name: [] for name in BRONZE_SCHEMA.names}
        for i in range(n):
            cid = random.randint(1, 500)
            created = now - timedelta(seconds=random.randint(0, 30 * 24 * 3600))
            cols["order_id"].append(start + i + 1)
            cols["customer_id"].append(cid)
            cols["restaurant_id"].append(random.randint(1, 60))
            cols["city"].append(random.choice(CITIES))
            cols["amount"].append(round(random.uniform(80, 1200), 2))
            cols["status"].append(random.choice(STATUSES))
            cols["customer_email"].append(f"user{cid}@example.com")
            cols["created_at"].append(created.isoformat())
            cols["_ingested_at"].append(ingested)
            cols["_contract_version"].append(1)
        write_deltalake(pipeline.BRONZE, pa.Table.from_pydict(cols, schema=BRONZE_SCHEMA), mode="append")
        print(f"bronze: {start + n} / {args.rows} rows")

    for step in (pipeline.silver_build, pipeline.silver_audit, pipeline.silver_publish,
                 pipeline.gold_build, pipeline.gold_audit, pipeline.gold_publish):
        print(f"-> {step.__name__}")
        step()
    print(f"\nDONE: synthetic lakehouse created in '{pipeline.LAKE}/' ({args.rows} orders).")


if __name__ == "__main__":
    main()
