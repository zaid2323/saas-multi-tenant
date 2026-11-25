"""Relay committed SaaS events to Kafka. Retries may repeat an event."""
import json
import time

from kafka import KafkaProducer
import psycopg

producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all",
                         value_serializer=lambda row: json.dumps(row).encode())
with psycopg.connect("postgresql://saas:saas-local-password@postgres:5432/saas", autocommit=True) as db:
    while True:
        with db.transaction():
            row = db.execute("SELECT id, event FROM order_outbox ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED").fetchone()
            if row:
                identifier, event = row
                key = f"{event['tenant_id']}:{event['order_id']}".encode()
                producer.send("orders", key=key, value=event).get(timeout=30)
                db.execute("DELETE FROM order_outbox WHERE id = %s", (identifier,))
        if not row:
            time.sleep(.5)
