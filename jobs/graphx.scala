import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

val root = sys.env.getOrElse("LAKE_ROOT", "s3a://lake").stripSuffix("/") + "/gold/graph_analysis"

def analyze(): Unit = {
  import spark.implicits._
  val started = System.nanoTime()
  val vertices = spark.read.parquet(s"$root/vertices")
  val edges = spark.read.parquet(s"$root/edges")
  val ids = vertices.select($"id", $"vertex_id")
  val tables = vertices.select("tenant_id").distinct().as[String].collect().sorted.map { tenant =>
    val v = vertices.where($"tenant_id" === tenant)
    val verticesRDD = v.select("vertex_id", "id").as[(Long, String)].rdd
    val edgesRDD = edges.where($"tenant_id" === tenant)
      .join(ids.toDF("src", "src_id"), Seq("src"))
      .join(ids.toDF("dst", "dst_id"), Seq("dst"))
      .select("src_id", "dst_id", "relation").as[(Long, Long, String)].rdd
      .map { case (src, dst, relation) => Edge(src, dst, relation) }
    val graph = Graph(verticesRDD, edgesRDD, "").cache()
    val degree = graph.degrees.toDF("vertex_id", "degree")
    val components = graph.connectedComponents().vertices.toDF("vertex_id", "component")
    val ranks = graph.pageRank(0.001).vertices.toDF("vertex_id", "pagerank")
    v.join(degree, Seq("vertex_id"), "left").join(components, Seq("vertex_id"))
      .join(ranks, Seq("vertex_id")).na.fill(0, Seq("degree"))
  }
  val metrics = tables.reduce(_.unionByName(_)).persist(StorageLevel.MEMORY_AND_DISK)
  metrics.orderBy(desc("pagerank")).show(20, false)
  val expected = spark.read.parquet(s"$root/degrees").select($"id", $"degree".as("frames_degree"))
  val comparison = metrics.select("id", "tenant_id", "degree").join(expected, Seq("id"), "full")
  val differences = comparison.where(not(col("degree").eqNullSafe(col("frames_degree")))).count()
  println(s"GraphX / GraphFrames : ${comparison.count()} sommets comparés, $differences écarts")
  require(differences == 0, "GraphX and GraphFrames degree mismatch")
  comparison.show(20, false)
  metrics.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$root/graphx")
  comparison.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$root/comparison")
  println(s"GraphX secondes (calculs, comparaison et exports) : ${(System.nanoTime() - started) / 1e9}")
  metrics.unpersist()
}

try {
  analyze()
  spark.stop()
  System.exit(0)
} catch {
  case e: Throwable =>
    e.printStackTrace()
    System.exit(1)
}
