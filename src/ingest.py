"""Consumes orders.raw, checks each record against the data contract,
writes valid records to the Bronze Delta table and bad ones to the DLQ.
Usage: python src/ingest.py
"""
import json, time
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import write_deltalake

from contract import load_contract, validate

CONTRACT_PATH = "contracts/orders.yaml"
BRONZE = "lakehouse/bronze/orders"
DLQ = "lakehouse/dlq/orders"
TOPIC_IN, TOPIC_DLQ = "orders.raw", "orders.dlq"
BATCH = 50000          # records per Delta commit (big batches avoid the "small files" problem)

BRONZE_SCHEMA = pa.schema([
    ("order_id", pa.int64()), ("customer_id", pa.int64()), ("restaurant_id", pa.int64()),
    ("city", pa.string()), ("amount", pa.float64()), ("status", pa.string()),
    ("customer_email", pa.string()), ("created_at", pa.string()),
    ("_ingested_at", pa.string()), ("_contract_version", pa.int64()),
])
DLQ_SCHEMA = pa.schema([
    ("order_id", pa.int64()), ("errors", pa.string()), ("raw", pa.string()),
    ("_ingested_at", pa.string()), ("_contract_version", pa.int64()),
])


def split_batch(records, contract):
    """Return (valid_rows, dlq_rows) for a list of decoded dict records."""
    now = datetime.now(timezone.utc).isoformat()
    version = contract["version"]
    valid, bad = [], []
    for rec in records:
        errors = validate(rec, contract)
        if errors:
            bad.append({"order_id": rec.get("order_id"), "errors": ";".join(errors),
                        "raw": json.dumps(rec), "_ingested_at": now, "_contract_version": version})
        else:
            row = {k: rec[k] for k in contract["fields"]}
            row.update({"_ingested_at": now, "_contract_version": version})
            valid.append(row)
    return valid, bad


def write_batch(valid, bad):
    if valid:
        write_deltalake(BRONZE, pa.Table.from_pylist(valid, schema=BRONZE_SCHEMA), mode="append")
    if bad:
        write_deltalake(DLQ, pa.Table.from_pylist(bad, schema=DLQ_SCHEMA), mode="append")


def send_dlq(producer, row):
    while True:
        try:
            producer.produce(TOPIC_DLQ, value=json.dumps(row))
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.5)


def main():
    from confluent_kafka import Consumer, Producer
    contract = load_contract(CONTRACT_PATH)
    consumer = Consumer({"bootstrap.servers": "localhost:19092", "group.id": "bronze-writer",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    dlq_producer = Producer({"bootstrap.servers": "localhost:19092"})
    consumer.subscribe([TOPIC_IN])
    print("ingest running. Ctrl+C to stop.")
    buffer, last_flush, tv, tb = [], time.time(), 0, 0
    while True:
        for msg in consumer.consume(num_messages=5000, timeout=1.0):
            if msg.error():
                continue
            try:
                buffer.append(json.loads(msg.value()))
            except json.JSONDecodeError:
                buffer.append({"_unparseable": msg.value().decode("utf-8", "replace")})
        if buffer and (len(buffer) >= BATCH or time.time() - last_flush > 3):
            valid, bad = split_batch(buffer, contract)
            write_batch(valid, bad)
            for row in bad:
                send_dlq(dlq_producer, row)
            dlq_producer.flush()
            consumer.commit(asynchronous=False)
            tv, tb = tv + len(valid), tb + len(bad)
            print(f"bronze +{len(valid)}  dlq +{len(bad)}   (totals: bronze {tv}, dlq {tb})")
            buffer, last_flush = [], time.time()


if __name__ == "__main__":
    main()
