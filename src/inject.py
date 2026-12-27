"""Injects a schema failure into the source database.
Usage: python src/inject.py rename   |   python src/inject.py restore
"""
import sys
import psycopg2

DSN = "host=localhost port=5433 dbname=shop user=app password=app"
SQL = {
    "rename": "ALTER TABLE orders RENAME COLUMN amount TO order_amount",
    "restore": "ALTER TABLE orders RENAME COLUMN order_amount TO amount",
}

if len(sys.argv) != 2 or sys.argv[1] not in SQL:
    sys.exit("usage: python src/inject.py rename|restore")
conn = psycopg2.connect(DSN)
conn.cursor().execute(SQL[sys.argv[1]])
conn.commit()
print("done:", sys.argv[1])
