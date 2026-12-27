"""Reads new rows from the source Postgres table and publishes them to Redpanda.
(A simple stand-in for Debezium CDC: it follows the primary key.)
Usage: python src/producer.py
"""
import json, os, time
import psycopg2
from confluent_kafka import Producer

DSN = "host=localhost port=5433 dbname=shop user=app password=app"
TOPIC = "orders.raw"
CHECKPOINT = ".checkpoint"
BATCH = 20000
producer = Producer({"bootstrap.servers": "localhost:19092", "linger.ms": 50})


def read_checkpoint():
    return int(open(CHECKPOINT).read()) if os.path.exists(CHECKPOINT) else 0


def send(key, value):
    while True:
        try:
            producer.produce(TOPIC, key=key, value=value)
            producer.poll(0)
            return
        except BufferError:       # local queue full: let it drain, then retry
            producer.poll(0.5)


def main():
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    last = read_checkpoint()
    total = 0
    print(f"starting after order_id={last}. Ctrl+C to stop.")
    while True:
        cur = conn.cursor()
        cur.execute("SELECT row_to_json(t) FROM orders t WHERE order_id > %s ORDER BY order_id LIMIT %s",
                    (last, BATCH))
        rows = [r[0] for r in cur.fetchall()]
        for row in rows:
            send(str(row["order_id"]), json.dumps(row))
            last = row["order_id"]
        if rows:
            producer.flush()
            open(CHECKPOINT, "w").write(str(last))
            total += len(rows)
            print(f"published {len(rows)} rows (total {total}), last order_id={last}")
        if len(rows) < BATCH:
            time.sleep(2)


if __name__ == "__main__":
    main()
