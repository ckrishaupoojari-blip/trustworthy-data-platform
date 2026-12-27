"""Continuously inserts new orders into the source database (a live stream of orders).
Usage: python src/live_generator.py --rate 20 [--null-rate 0.05]
   --rate       orders per second
   --null-rate  fraction of orders with a missing amount (they will be rejected into the DLQ)
"""
import argparse, time
import psycopg2

DSN = "host=localhost port=5433 dbname=shop user=app password=app"

SQL = """
INSERT INTO orders (customer_id, restaurant_id, city, {col}, status, customer_email, created_at)
SELECT c, (random()*59+1)::int,
       (ARRAY['Mumbai','Pune','Delhi','Bengaluru','Chennai'])[1+floor(random()*5)::int],
       CASE WHEN random() < %s THEN NULL ELSE round((80+random()*1120)::numeric, 2) END,
       (ARRAY['placed','delivered','cancelled'])[1+floor(random()*3)::int],
       'user'||c||'@example.com', now()
FROM (SELECT (random()*499+1)::int AS c FROM generate_series(1, %s)) s
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=int, default=20)
    ap.add_argument("--null-rate", type=float, default=0.0)
    args = ap.parse_args()
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    cur = conn.cursor()
    total, last_report = 0, time.time()
    print(f"live generator: {args.rate} orders/s (null rate {args.null_rate}). Ctrl+C to stop.")
    while True:
        started = time.time()
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name='orders'")
        cols = {r[0] for r in cur.fetchall()}
        col = "order_amount" if "order_amount" in cols else "amount"      # follows a column rename
        cur.execute(SQL.format(col=col), (args.null_rate, args.rate))
        total += args.rate
        if time.time() - last_report >= 10:
            print(f"  {total} orders created so far")
            last_report = time.time()
        time.sleep(max(0.0, 1.0 - (time.time() - started)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("stopped.")
