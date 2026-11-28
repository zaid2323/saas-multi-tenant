import json
import sys
from pathlib import Path

from common import F, LAKE, session

spark = session("05-recovery-audit")
label = sys.argv[1]
assert label in {"before", "after"}
raw = spark.read.json(f"{LAKE}/bronze/orders_raw")
silver = spark.read.parquet(f"{LAKE}/silver/orders_clean")
raw_keys = ["topic", "partition", "offset"]
silver_keys = ["tenant_id", "order_id", "status"]
partitions = raw.groupBy("partition").agg(
    F.min("offset").alias("minimum"), F.max("offset").alias("maximum"),
    F.count("*").alias("records"), F.countDistinct("offset").alias("distinct_offsets")
)
state = dict(
    bronze=raw.count(), bronze_unique=raw.select(*raw_keys).distinct().count(),
    silver=silver.count(), silver_unique=silver.select(*silver_keys).distinct().count(),
    partitions=[row.asDict() for row in partitions.orderBy("partition").collect()],
)
latency = raw.selectExpr(
    "unix_millis(to_timestamp(spark_batch_time)) - unix_millis(to_timestamp(kafka_timestamp)) AS lag_ms"
).agg(F.expr("percentile_approx(lag_ms, array(0.5, 0.95))").alias("quantiles")).first()
state["kafka_to_bronze_batch_ms_p50_p95"] = latency.quantiles
assert state["bronze"] == state["bronze_unique"]
assert state["silver"] == state["silver_unique"]
for partition in state["partitions"]:
    assert partition["maximum"] - partition["minimum"] + 1 == partition["distinct_offsets"]
out = Path("/project/artifacts") / f"recovery-{label}.json"
out.write_text(json.dumps(state, indent=2))
print(json.dumps(state, indent=2))
if label == "after":
    before = json.loads(out.with_name("recovery-before.json").read_text())
    assert state["bronze"] > before["bronze"]
    after = {item["partition"]: item for item in state["partitions"]}
    for item in before["partitions"]:
        existing = after[item["partition"]]
        assert existing["minimum"] == item["minimum"] and existing["maximum"] >= item["maximum"]
spark.stop()
