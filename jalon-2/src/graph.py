from time import perf_counter

from graphframes import GraphFrame
from common import F, GRAPH, session

spark = session("06-GraphFrames")
started = perf_counter()
tenants = ("atlas", "ocean")
vertices = []
edges = []
for index, tenant in enumerate(tenants, 1):
    for kind, count, prefix in (("user", 6, 100), ("role", 4, 200), ("resource", 5, 300)):
        vertices.extend((f"{tenant}:{kind}:{i}", index * 1000 + prefix + i, tenant, kind)
                        for i in range(1, count + 1))
    for user in range(1, 7):
        assigned = range(1, 5) if user == 1 else [1 + user % 4]
        edges.extend((f"{tenant}:user:{user}", f"{tenant}:role:{role}", tenant, "HAS_ROLE")
                     for role in assigned)
    for role in range(1, 5):
        for resource in (1, role + 1):
            edges.append((f"{tenant}:role:{role}", f"{tenant}:resource:{resource}", tenant, "CAN_ACCESS"))

# Test fixture for the isolation check. It never enters the analytical graph.
edges.append(("atlas:user:2", "ocean:role:1", "atlas", "HAS_ROLE"))
v = spark.createDataFrame(vertices, "id string, vertex_id long, tenant_id string, type string")
raw = spark.createDataFrame(edges, "src string, dst string, tenant_id string, relation string")
checked = (raw.join(v.selectExpr("id AS src", "tenant_id AS src_tenant"), "src", "left")
           .join(v.selectExpr("id AS dst", "tenant_id AS dst_tenant"), "dst", "left"))
isolated = ((F.col("src_tenant") == F.col("tenant_id")) & (F.col("dst_tenant") == F.col("tenant_id")))
violations = checked.filter(~F.coalesce(isolated, F.lit(False)))
clean = checked.filter(isolated).select(*raw.columns)
violations.show(truncate=False)
assert violations.count() == 1
assert clean.count() + violations.count() == raw.count()
v.groupBy("tenant_id", "type").count().show()
clean.groupBy("tenant_id", "relation").count().show()
graph = GraphFrame(v, clean)
motifs = (graph.find("(u)-[has]->(r); (r)-[access]->(x)")
          .filter("has.relation = 'HAS_ROLE' AND access.relation = 'CAN_ACCESS'")
          .selectExpr("u.tenant_id AS tenant_id", "u.id AS user_id", "r.id AS role_id", "x.id AS resource_id"))
motifs.show(20, False)
degrees = (v.join(graph.inDegrees, "id", "left").join(graph.outDegrees, "id", "left")
           .fillna(0, ["inDegree", "outDegree"])
           .withColumn("degree", F.col("inDegree") + F.col("outDegree")))
concentration = motifs.groupBy("tenant_id", "resource_id").agg(F.countDistinct("user_id").alias("users"))
alerts = (degrees.filter("type = 'user' AND outDegree >= 3")
          .selectExpr("tenant_id", "id", "'Au moins 3 rôles' AS reason", "outDegree AS metric")
          .unionByName(concentration.filter("users >= 5").selectExpr(
              "tenant_id", "resource_id AS id", "'Au moins 5 utilisateurs distincts' AS reason", "users AS metric")))
alerts.show(truncate=False)
for name, table in [("vertices", v), ("edges", clean), ("motifs", motifs), ("degrees", degrees),
                    ("alerts", alerts), ("isolation_violations", violations)]:
    table.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{GRAPH}/{name}")
print("GraphFrames secondes (contrôles, calculs et exports)", perf_counter() - started)
spark.stop()
