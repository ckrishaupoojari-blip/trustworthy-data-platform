"""Creates the orders table (if needed) and inserts fake orders.
Usage: python src/generator.py --rows 200 [--null-rate 0.3]
"""
import argparse, random
import psycopg2

DSN = "host=localhost port=5433 dbname=shop user=app password=app"
CITIES = ["Mumbai", "Pune", "Delhi", "Bengaluru", "Chennai"]
STATUSES = ["placed", "delivered", "cancelled"]

DDL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id       BIGSERIAL PRIMARY KEY,
    customer_id    INT,
    restaurant_id  INT,
    city           TEXT,
    amount         NUMERIC(10,2),
    status         TEXT,
    customer_email TEXT,
    created_at     TIMESTAMPTZ DEFAULT now()
);
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100)
    ap.add_argument("--null-rate", type=float, default=0.0,
                    help="fraction of rows whose amount is NULL (null spike)")
    args = ap.parse_args()

    conn = psycopg2.connect(DSN)
    cur = conn.cursor()
    cur.execute(DDL)
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_name='orders'")
    cols = {r[0] for r in cur.fetchall()}
    amount_col = "order_amount" if "order_amount" in cols else "amount"  # follows a column rename

    for _ in range(args.rows):
        cid = random.randint(1, 500)
        amount = None if random.random() < args.null_rate else round(random.uniform(80, 1200), 2)
        cur.execute(
            f"INSERT INTO orders (customer_id, restaurant_id, city, {amount_col}, status, customer_email) "
            "VALUES (%s,%s,%s,%s,%s,%s)",
            (cid, random.randint(1, 60), random.choice(CITIES), amount,
             random.choice(STATUSES), f"user{cid}@example.com"),
        )
    conn.commit()
    print(f"inserted {args.rows} rows (amount column: {amount_col})")


if __name__ == "__main__":
    main()
