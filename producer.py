"""Generate repeatable restaurant and order fixtures or publish orders to Kafka."""
import argparse
from datetime import datetime, timedelta, timezone
from itertools import count
import json
from pathlib import Path
import random
import time

CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger", "Fès"]
TENANTS = ["atlas", "ocean"]


def restaurants():
    return [
        dict(restaurant_id=f"R-{i:03}", name=f"Restaurant {i}",
             city=CITIES[i % 5], category=["pizza", "tacos", "sushi", "marocain"][i % 4],
             latitude=33.5 + i / 1000, longitude=-7.6 + i / 1000)
        for i in range(1, 201)
    ]


def events(reference, live, seed):
    rng = random.Random(seed)
    last = None
    for seq in count():
        if last and rng.random() < .02:
            yield last.copy()
            continue
        now = datetime.now(timezone.utc) if live else (
            datetime(2026, 11, 15, tzinfo=timezone.utc) + timedelta(seconds=seq / 20)
        )
        if rng.random() < .05:
            now -= timedelta(seconds=rng.randint(1, 900))
        order = seq // 3
        identity = random.Random(f"{seed}:{order}")
        restaurant = identity.choice(reference)
        terminal = "CANCELLED" if identity.random() < .12 else "DELIVERED"
        city = restaurant["city"]
        last = dict(
            tenant_id=TENANTS[order % 2], order_id=f"ORD-{seed}-{order:09}",
            restaurant_id=restaurant["restaurant_id"], customer_id=f"C-{identity.randrange(1000):04}",
            city=city, status=("CREATED", "PICKED_UP", terminal)[seq % 3],
            amount_mad=identity.randrange(4000, 35000) / 100, items_count=identity.randint(1, 7),
            distance_km=identity.randint(5, 110) / 10, courier_id=f"L-{CITIES.index(city)}-{identity.randint(1, 12):02}",
            event_time=now.isoformat().replace("+00:00", "Z"),
        )
        yield last


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int)
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--bootstrap", default="kafka:9092")
    args = parser.parse_args()
    if args.rate <= 0 or args.n is not None and args.n < 1:
        parser.error("--rate et --n doivent être positifs")
    root = Path("data")
    root.mkdir(exist_ok=True)
    reference = restaurants()
    if args.mode == "file":
        with (root / "restaurants.json").open("w", encoding="utf-8") as out:
            out.writelines(json.dumps(row, ensure_ascii=False) + "\n" for row in reference)
    live = args.mode == "kafka"
    seed = args.seed if args.seed is not None else time.time_ns() if live else 42
    stream = events(reference, live, seed)
    if not live:
        with (root / "orders_history.jsonl").open("w", encoding="utf-8") as out:
            out.writelines(json.dumps(next(stream), ensure_ascii=False) + "\n" for _ in range(args.n or 50000))
        return
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all",
                             value_serializer=lambda row: json.dumps(row).encode())
    start = time.monotonic()
    try:
        for index, row in enumerate(stream, 1):
            producer.send("orders", key=row["order_id"].encode(), value=row).get(timeout=30)
            if index % 100 == 0:
                print(f"events={index} events/s={index / max(time.monotonic() - start, .001):.2f}", flush=True)
            if index == args.n:
                break
            time.sleep(max(0, start + index / args.rate - time.monotonic()))
    finally:
        producer.close()


if __name__ == "__main__":
    main()
