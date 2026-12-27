"""Simulates a bug upstream that passes the contract but is still wrong.
Usage: python src/inject_bronze.py bigamount   -> appends 500 orders with absurd amounts to Bronze
       python src/inject_bronze.py rollback    -> restores Bronze to the version before the injection
"""
import sys
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from ingest import BRONZE, BRONZE_SCHEMA

MARK = ".bronze_good_version"
cmd = sys.argv[1] if len(sys.argv) == 2 else ""

if cmd == "bigamount":
    dt = DeltaTable(BRONZE)
    open(MARK, "w").write(str(dt.version()))
    start = 9_000_000_000      # far above real order ids, so bad rows never collide with live orders
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"order_id": start + i, "customer_id": 1, "restaurant_id": 1, "city": "Pune",
             "amount": 9999999.0, "status": "delivered", "customer_email": "bug@example.com",
             "created_at": now, "_ingested_at": now, "_contract_version": 1} for i in range(500)]
    write_deltalake(BRONZE, pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA), mode="append")
    print(f"injected 500 bad-amount orders (Bronze was at version {open(MARK).read()})")
elif cmd == "rollback":
    v = int(open(MARK).read())
    DeltaTable(BRONZE).restore(v)
    print(f"Bronze restored to version {v}")
else:
    sys.exit("usage: python src/inject_bronze.py bigamount|rollback")
