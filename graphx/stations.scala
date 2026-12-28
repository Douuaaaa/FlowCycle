import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

object FlowCycleGraph {
  def run(): Unit = {
    val root = sys.env.getOrElse("FLOWCYCLE_ROOT", sys.props("user.dir"))
    val ds = sys.env.getOrElse("FLOWCYCLE_DATASET", "demo")
    require(Set("demo","real").contains(ds))
    val out = s"$root/outputs/$ds"
    val flows = spark.read.option("header", "true").csv(s"$out/edges_csv")
      .select($"start_station_id", $"end_station_id", $"weight".cast("long"))
      .filter($"weight" > 0).cache()
    val ids = flows.select($"start_station_id".as("station")).union(flows.select($"end_station_id".as("station")))
      .distinct().as[String].rdd.sortBy(s => s).zipWithIndex().map{case (s,i)=>(s,i)}.cache()
    val idDf = ids.toDF("station","vid")
    val joined = flows.join(idDf.withColumnRenamed("vid","src"), $"start_station_id" === $"station").drop("station")
      .join(idDf.withColumnRenamed("vid","dst"), $"end_station_id" === $"station").drop("station")
    val edges: RDD[Edge[Long]] = joined.select($"src",$"dst",$"weight").rdd.map(r=>Edge(r.getLong(0),r.getLong(1),r.getLong(2)))
    val vertices = ids.map{case(s,i)=>(i,s)}
    val g = Graph(vertices,edges).cache()
    val in = g.aggregateMessages[Long](ctx=>ctx.sendToDst(ctx.attr),_+_)
    val outWeight = g.aggregateMessages[Long](ctx=>ctx.sendToSrc(ctx.attr),_+_)
    // PageRank sur la topologie orientée ; le poids des trajets sert séparément aux flux.
    val ranks = g.staticPageRank(12).vertices
    val ranked = g.vertices.leftOuterJoin(in).leftOuterJoin(outWeight).join(ranks).map{
      case (vid,(((name, incoming),outgoing),rank)) => (name,incoming.getOrElse(0L),outgoing.getOrElse(0L),rank)
    }.toDF("station_id","arrivals","departures","pagerank")
    ranked.write.mode("overwrite").parquet(s"$out/graph_metrics")
    ranked.orderBy(desc("departures")).show(10,false)
    println("FLOWCYCLE_GRAPH_OK")
  }
}
FlowCycleGraph.run()
