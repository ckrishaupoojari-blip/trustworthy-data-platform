"""Prints row counts and a few DLQ reasons.  Usage: python src/show.py"""
from collections import Counter
from deltalake import DeltaTable

for name, path in [("bronze", "lakehouse/bronze/orders"), ("dlq", "lakehouse/dlq/orders")]:
    try:
        dt = DeltaTable(path)
        t = dt.to_pyarrow_table(columns=["errors"]) if name == "dlq" else dt.to_pyarrow_table(columns=["order_id"])
        print(f"{name}: {t.num_rows} rows (delta version {dt.version()})")
        if name == "dlq":
            c = Counter(e for errs in t.column("errors").to_pylist() for e in errs.split(";"))
            print("  top violations:", c.most_common(5))
    except Exception:
        print(f"{name}: (empty)")
