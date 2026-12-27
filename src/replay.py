"""Replays DLQ records after a fix: renames old column names to the contract's names,
re-checks every record, moves the good ones to Bronze and keeps the rest in the DLQ.
Usage: python src/replay.py order_amount=amount
"""
import json, sys
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from contract import load_contract, validate
from ingest import BRONZE, DLQ, BRONZE_SCHEMA, DLQ_SCHEMA, CONTRACT_PATH

renames = dict(a.split("=") for a in sys.argv[1:])        # e.g. {"order_amount": "amount"}
contract = load_contract(CONTRACT_PATH)

try:
    dlq_rows = DeltaTable(DLQ).to_pyarrow_table().to_pylist()
except Exception:
    sys.exit("DLQ is empty - nothing to replay.")

now = datetime.now(timezone.utc).isoformat()
fixed, remaining = [], []
for row in dlq_rows:
    rec = {renames.get(k, k): v for k, v in json.loads(row["raw"]).items()}
    errors = validate(rec, contract)
    if errors:
        row["errors"] = ";".join(errors)
        remaining.append(row)
    else:
        out = {k: rec[k] for k in contract["fields"]}
        out.update({"_ingested_at": now, "_contract_version": contract["version"]})
        fixed.append(out)

if fixed:
    write_deltalake(BRONZE, pa.Table.from_pylist(fixed, schema=BRONZE_SCHEMA), mode="append")
write_deltalake(DLQ, pa.Table.from_pylist(remaining, schema=DLQ_SCHEMA), mode="overwrite")
print(f"replayed {len(fixed)} records into Bronze; {len(remaining)} still in DLQ")
