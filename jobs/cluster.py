from common import session

spark = session("01-cluster")
sc = spark.sparkContext
tasks = sc.parallelize(range(20)).count()
print(dict(version=spark.version, master=sc.master, appName=sc.appName,
           defaultParallelism=sc.defaultParallelism, tasks=tasks))
spark.stop()
