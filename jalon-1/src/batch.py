from time import perf_counter

from common import F, HISTORY, LAKE, ORDERS, distance_band, distance_expression, enrich, reference, session, valid

spark = session("03-DataFrame et SQL")
rows = valid(spark.read.schema(ORDERS).json(HISTORY))
delivered = rows.filter("status = 'DELIVERED'")

started = perf_counter()
df_revenue = delivered.groupBy("city").agg(F.sum("amount_mad").alias("ca_mad")).orderBy("city")
df_revenue.show()
print("DataFrame secondes", perf_counter() - started)

delivered.createOrReplaceTempView("delivered")
started = perf_counter()
sql_revenue = spark.sql("SELECT city, SUM(amount_mad) AS ca_mad FROM delivered GROUP BY city ORDER BY city")
sql_revenue.show()
print("SQL secondes", perf_counter() - started)
assert df_revenue.collect() == sql_revenue.collect()

joined = enrich(rows, reference(spark))
joined.explain(True)
joined.filter("status = 'DELIVERED'").groupBy("city", "category").sum("amount_mad").show(50)
distance = rows.select("distance_km").cache()
distance.count()
python_udf = F.udf(distance_band, "string")
counts = []
for name, expression in [("UDF", python_udf(F.col("distance_km"))),
                         ("Catalyst", distance_expression(F.col("distance_km")))]:
    started = perf_counter()
    counts.append(distance.groupBy(expression.alias("band")).count().orderBy("band").collect())
    print(name, counts[-1], "secondes", perf_counter() - started)
assert counts[0] == counts[1]
joined.write.mode("overwrite").partitionBy("city").parquet(f"{LAKE}/silver/orders_history")
spark.stop()
