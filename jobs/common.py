import os

from pyspark.sql import SparkSession, functions as F, types as T

LAKE = os.environ.get("LAKE_ROOT", "s3a://lake").rstrip("/")
HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"
RESTAURANTS = f"{LAKE}/bronze/reference/restaurants.json"
GOLD = f"{LAKE}/gold/kpi_city_10min"
GRAPH = f"{LAKE}/gold/graph_analysis"

ORDERS = T.StructType([
    T.StructField(name, kind) for name, kind in [
        *[(name, T.StringType()) for name in (
            "tenant_id", "order_id", "restaurant_id", "customer_id", "city", "status", "courier_id"
        )],
        ("amount_mad", T.DecimalType(12, 2)), ("items_count", T.IntegerType()),
        ("distance_km", T.DoubleType()), ("event_time", T.TimestampType()),
    ]
])
REFERENCE = T.StructType([
    T.StructField(name, T.StringType()) for name in ("restaurant_id", "name", "city", "category")
] + [T.StructField(name, T.DoubleType()) for name in ("latitude", "longitude")])
VALID_STATUSES = ("CREATED", "PICKED_UP", "DELIVERED", "CANCELLED")


def session(name):
    spark = SparkSession.builder.appName(name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def reference(spark):
    return spark.read.schema(REFERENCE).json(RESTAURANTS).drop("city")


def distance_band(distance):
    if distance is None:
        return None
    if distance < 2:
        return "court"
    if distance <= 5:
        return "moyen"
    return "long"


def distance_expression(value):
    return (F.when(value.isNull(), F.lit(None).cast("string"))
            .when(value < 2, "court").when(value <= 5, "moyen").otherwise("long"))


def valid(rows):
    return rows.dropna(subset=["tenant_id", "order_id", "restaurant_id", "city", "event_time",
                               "status", "amount_mad", "distance_km"]).filter(
        F.col("status").isin(*VALID_STATUSES)
        & (F.col("amount_mad") >= 0) & (F.col("distance_km") >= 0)
    )


def enrich(rows, restaurants):
    return rows.join(F.broadcast(restaurants), "restaurant_id", "left").withColumn(
        "distance_band", distance_expression(F.col("distance_km"))
    )
