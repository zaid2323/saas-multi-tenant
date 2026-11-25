from decimal import Decimal
import json
from time import perf_counter

from common import HISTORY, session

spark = session("02-RDD")
sc = spark.sparkContext
started = perf_counter()
delivered = (sc.textFile(HISTORY)
             .map(lambda line: json.loads(line, parse_float=Decimal))
             .filter(lambda row: row["status"] == "DELIVERED").cache())
revenue = delivered.map(lambda row: (row["city"], row["amount_mad"])).reduceByKey(lambda a, b: a + b)
print("CA par ville", sorted(revenue.collect()), "secondes", perf_counter() - started)
basket = delivered.map(lambda row: (row["city"], (row["amount_mad"], 1))).reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)
print("Panier moyen", sorted(basket.mapValues(lambda value: round(value[0] / value[1], 2)).collect()))
print("Top 5", delivered.map(lambda row: (row["restaurant_id"], 1)).reduceByKey(
    lambda a, b: a + b
).takeOrdered(5, key=lambda row: (-row[1], row[0])))
print(revenue.toDebugString().decode())
print("Transformations : map, filter, reduceByKey, mapValues. Actions : collect, takeOrdered.")
spark.stop()
