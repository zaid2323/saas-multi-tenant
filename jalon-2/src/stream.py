import argparse
import json
import time

from common import F, GOLD, LAKE, ORDERS, enrich, reference, session, valid

parser = argparse.ArgumentParser()
parser.add_argument("mode", choices=["observe", "ingest", "kpi", "history"])
parser.add_argument("--trigger", default="10 seconds")
parser.add_argument("--max-offsets", type=int, default=10000)
parser.add_argument("--once", action="store_true", help="Traiter les données disponibles puis s'arrêter")
args = parser.parse_args()
spark = session(f"04-05-{args.mode}")
SILVER = f"{LAKE}/silver/orders_clean"

if args.mode == "history":
    spark.read.format("delta").load(GOLD).orderBy(F.desc("window.start")).show(20, False)
    spark.sql(f"DESCRIBE HISTORY delta.\x60{GOLD}\x60").show(20, False)
    spark.stop()
    raise SystemExit(0)


def kafka():
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "orders").option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", args.max_offsets)
            .option("groupIdPrefix", "saas-orders").load())


def start(frame, name, fmt, mode="append", path=None, partitions=()):
    writer = (frame.writeStream.queryName(name).format(fmt).outputMode(mode)
              .option("checkpointLocation", f"{LAKE}/checkpoints/{name}"))
    if partitions:
        writer = writer.partitionBy(*partitions)
    if fmt == "console":
        writer = writer.option("truncate", "false")
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=args.trigger)
    return writer.start(path) if path else writer.start()


if args.mode in ("observe", "ingest"):
    envelope = kafka().selectExpr("CAST(value AS STRING) AS payload", "topic", "partition", "offset",
                                  "timestamp AS kafka_timestamp", "current_timestamp() AS spark_batch_time")
    parsed = envelope.select(F.from_json("payload", ORDERS).alias("order"), "partition", "offset").select(
        "order.*", "partition", "offset"
    )
    clean = valid(parsed)
    timed = clean.withWatermark("event_time", "10 minutes")

if args.mode == "observe":
    queries = [
        start(envelope, "console_raw", "console"),
        start(clean.groupBy("tenant_id", "city", "status").count(), "console_counts", "console", "complete"),
        start(timed.groupBy("tenant_id", "city", F.window("event_time", "1 minute")).count(),
              "console_watermark", "console"),
    ]
elif args.mode == "ingest":
    # This Spark 3.5 API bounds key state even though event_time is outside the business key.
    deduplicated = timed.dropDuplicatesWithinWatermark(["tenant_id", "order_id", "status"])
    enriched = enrich(deduplicated, reference(spark)).withColumn("date", F.to_date("event_time"))
    queries = [
        start(envelope, "bronze", "json", path=f"{LAKE}/bronze/orders_raw"),
        start(enriched, "silver", "parquet", path=SILVER, partitions=("city", "date")),
    ]
else:
    schema = spark.read.parquet(SILVER).schema
    events = spark.readStream.schema(schema).parquet(SILVER).withWatermark("event_time", "10 minutes")
    terminal = events.filter(F.col("status").isin("DELIVERED", "CANCELLED"))
    city_keys = ["tenant_id", "city"]
    tumbling = terminal.groupBy(*city_keys, F.window("event_time", "10 minutes")).agg(
        F.count("*").alias("orders"),
        F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0)).alias("ca_mad"),
    )
    sliding = terminal.groupBy(*city_keys, F.window("event_time", "10 minutes", "5 minutes")).agg(
        F.avg(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancellation_rate")
    )
    sessions = (events.filter(F.col("courier_id").isNotNull())
                .groupBy(*city_keys, "courier_id", F.session_window("event_time", "5 minutes")).count()
                .withColumn("duration_seconds", F.expr(
                    "unix_timestamp(session_window.end) - unix_timestamp(session_window.start)"))
                .withColumn("activity_span_seconds", F.col("duration_seconds") - 300))
    queries = [
        start(tumbling, "gold_tumbling", "delta", path=GOLD),
        start(sliding, "gold_sliding", "parquet", path=f"{LAKE}/gold/cancellations"),
        start(sessions, "gold_sessions", "parquet", path=f"{LAKE}/gold/courier_sessions"),
    ]

last = {}
try:
    while True:
        for query in queries:
            error = query.exception()
            if error:
                raise error
            for progress in query.recentProgress:
                if progress["batchId"] > last.get(query.name, -1):
                    print(json.dumps(progress), flush=True)
                    last[query.name] = progress["batchId"]
        if not any(query.isActive for query in queries):
            break
        time.sleep(2)
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()
