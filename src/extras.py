"""Two small extra pipelines used to demonstrate selective containment.
build_exec_report   -> READS Gold  (so it is downstream of the orders pipeline)
refresh_restaurants -> independent of orders (must keep running during an incident)
"""
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import write_deltalake

from pipeline import LAKE, GOLD, _query, _read

CUISINES = ["North Indian", "South Indian", "Chinese", "Pizza", "Biryani", "Desserts"]
CITIES = ["Mumbai", "Pune", "Delhi", "Bengaluru", "Chennai"]


def build_exec_report(**_):
    out = _query("""
        SELECT city,
               sum(orders) AS orders_7d,
               round(sum(revenue), 2) AS revenue_7d
        FROM gold
        WHERE order_date >= (SELECT max(order_date) FROM gold) - 6
        GROUP BY city
        ORDER BY revenue_7d DESC
    """, gold=_read(GOLD))
    write_deltalake(f"{LAKE}/gold/executive_report", out, mode="overwrite")
    print(f"build_exec_report: {out.num_rows} cities")


def refresh_restaurants(**_):
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"restaurant_id": i, "name": f"Restaurant {i}", "cuisine": CUISINES[i % len(CUISINES)],
             "city": CITIES[i % len(CITIES)], "refreshed_at": now} for i in range(1, 61)]
    write_deltalake(f"{LAKE}/silver/restaurants", pa.Table.from_pylist(rows), mode="overwrite")
    print("refresh_restaurants: 60 restaurants refreshed")
