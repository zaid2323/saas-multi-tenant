"""Send on-time records, then a record 15 minutes behind the watermark."""
from datetime import datetime, timedelta, timezone
import time

from kafka import KafkaProducer
from producer import events, restaurants
import json

producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all",
                         value_serializer=lambda row: json.dumps(row).encode())
source = events(restaurants(), True, time.time_ns())
fixture = next(source)
now = datetime.now(timezone.utc)
for label, instant, pause in [
    ("on-time", now, 25),
    ("advances-watermark", now + timedelta(seconds=20), 25),
    ("late-15m", now - timedelta(minutes=15), 0),
]:
    row = dict(fixture, order_id=f"{fixture['order_id']}-{label}", status="DELIVERED",
               event_time=instant.isoformat())
    result = producer.send("orders", value=row).get(timeout=30)
    print(label, row["event_time"], result.partition, result.offset, flush=True)
    time.sleep(pause)
producer.close()
