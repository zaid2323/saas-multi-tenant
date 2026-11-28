import json
from pathlib import Path

from common import F, GOLD, GRAPH, session

spark = session("Dashboard export")
payload = {}
metrics = spark.read.format("delta").load(GOLD)
for tenant in ("atlas", "ocean"):
    kpi = metrics.filter(F.col("tenant_id") == tenant).orderBy(F.desc("window.start")).limit(40)
    item = {"kpi": [json.loads(row) for row in kpi.toJSON().collect()]}
    for key, table in [("vertices", "vertices"), ("edges", "edges"), ("alerts", "alerts"), ("ranks", "graphx")]:
        data = spark.read.parquet(f"{GRAPH}/{table}").filter(F.col("tenant_id") == tenant)
        item[key] = [json.loads(row) for row in data.toJSON().collect()]
    payload[tenant] = item
path = Path("/project/dashboard/data")
path.mkdir(exist_ok=True)
for tenant, item in payload.items():
    temporary = path / f"{tenant}.tmp"
    temporary.write_text(json.dumps(item, ensure_ascii=False), encoding="utf-8")
    temporary.replace(path / f"{tenant}.json")
spark.stop()
