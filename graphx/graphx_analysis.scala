// =====================================================================================
// Partie 6 — Analyse du réseau stations–trajets avec GraphX (Scala / RDD)
// Lancement : .\scripts\run_graphx.ps1   (spark-shell -i, Spark 3.5.3, Scala 2.12)
// Entrées  : s3a://lake/gold/graph_export/{vertices,edges_all}   (écrits par 06_graphframes.ipynb)
// Sorties  : s3a://lake/gold/graph_analysis/  (partitionné par city et result_type)
// =====================================================================================
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import spark.implicits._

val LAKE   = "s3a://lake"
val EXPORT = s"$LAKE/gold/graph_export"
val OUT    = s"$LAKE/gold/graph_analysis/"
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.shuffle.partitions", "8")

// ---------- mesure des temps ----------
val timings = scala.collection.mutable.ArrayBuffer[(String, Double)]()
def timed[A](label: String)(body: => A): A = {
  val t0 = System.nanoTime()
  val r = body
  val s = (System.nanoTime() - t0) / 1e9
  timings += ((label, s))
  println(f"[TIMING] $label%-26s $s%.2f s")
  r
}

// ---------- projection sur le schéma commun de la couche Gold ----------
def gold(df: DataFrame, rt: String, city: String = "city", s1: String = null, s2: String = null,
         s3: String = null, period: String = null, m1: String = null, m2: String = null,
         detail: String = null): DataFrame = {
  def c(n: String, t: String) = if (n == null) lit(null).cast(t) else col(n).cast(t)
  df.select(c(city, "string").as("city"), lit(rt).as("result_type"),
    c(s1, "string").as("station_id"), c(s2, "string").as("station_id_2"), c(s3, "string").as("station_id_3"),
    c(period, "string").as("period"), c(m1, "double").as("metric"), c(m2, "double").as("metric2"),
    c(detail, "string").as("detail"))
}

// ---------- 1. Chargement et identifiants numériques ----------
val vDF = spark.read.parquet(s"$EXPORT/vertices")
val eDF = spark.read.parquet(s"$EXPORT/edges_all")
println(s"Parquet lus : ${vDF.count()} stations, ${eDF.count()} arêtes")

// un VertexId (Long) unique par station
val idDF = vDF.select("id").distinct().rdd.map(_.getString(0)).zipWithIndex().toDF("id", "vid").cache()

val vInfo = (vDF.join(idDF, "id")
  .select($"vid", $"id".as("station_id"), $"city", $"zone_type", $"capacity".cast("long").as("capacity"))
  .cache())

val vertices: RDD[(VertexId, (String, String, String, Long))] = vInfo.rdd.map { r =>
  (r.getAs[Long]("vid"),
   (r.getAs[String]("station_id"), r.getAs[String]("city"), r.getAs[String]("zone_type"),
    if (r.isNullAt(r.fieldIndex("capacity"))) 0L else r.getAs[Long]("capacity")))
}

val srcId = idDF.withColumnRenamed("id", "src").withColumnRenamed("vid", "svid")
val dstId = idDF.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dvid")
val edges: RDD[Edge[Double]] = (eDF.join(srcId, "src").join(dstId, "dst")
  .select($"svid", $"dvid", $"n_trips".cast("double"))
  .rdd.map(r => Edge(r.getLong(0), r.getLong(1), r.getDouble(2))))

val graph = Graph(vertices, edges).cache()
println(s"Graphe GraphX : ${graph.numVertices} sommets, ${graph.numEdges} arêtes")

// ---------- 2. Degrés (simples et pondérés par le nombre de trajets) ----------
val degs = timed("gx_degrees") {
  val inD  = graph.inDegrees.map { case (v, d) => (v, d.toLong) }.toDF("vid", "in_deg")
  val outD = graph.outDegrees.map { case (v, d) => (v, d.toLong) }.toDF("vid", "out_deg")
  val wIn  = graph.aggregateMessages[Double](ctx => ctx.sendToDst(ctx.attr), _ + _).map { case (v, w) => (v, w) }.toDF("vid", "arrivees")
  val wOut = graph.aggregateMessages[Double](ctx => ctx.sendToSrc(ctx.attr), _ + _).map { case (v, w) => (v, w) }.toDF("vid", "departs")
  val d = (vInfo.select("vid", "station_id", "city")
    .join(inD, Seq("vid"), "left").join(outD, Seq("vid"), "left")
    .join(wIn, Seq("vid"), "left").join(wOut, Seq("vid"), "left")
    .na.fill(0).cache())
  d.count()
  d
}
println("Top 10 par degré pondéré entrant (arrivées) :")
degs.orderBy(desc("arrivees")).show(10, false)

// ---------- 3. PageRank (20 itérations, resetProb = 0.15) ----------
val prGraph = timed("gx_pagerank") {
  val g = graph.staticPageRank(20, 0.15)
  g.vertices.count()
  g
}
val prDF = prGraph.vertices.map { case (v, r) => (v, r) }.toDF("vid", "pagerank")
val prOut = vInfo.select("vid", "station_id", "city", "zone_type").join(prDF, "vid").cache()
println("Stations les plus centrales (PageRank GraphX) :")
prOut.orderBy(desc("pagerank")).show(10, false)

// ---------- 4. Composantes connexes (sous-réseaux isolés) ----------
val cc = timed("gx_connected_components") {
  val g = graph.connectedComponents()
  g.vertices.count()
  g
}
val ccDF = cc.vertices.map { case (v, c) => (v, c) }.toDF("vid", "component")
val compSize = ccDF.groupBy("component").count().withColumnRenamed("count", "comp_size")
val ccOut = vInfo.select("vid", "station_id", "city").join(ccDF, "vid").join(compSize, "component").cache()
println("Composantes connexes :")
(ccOut.groupBy("component")
  .agg(count("*").as("stations"), countDistinct("city").as("nb_villes"), first("city").as("ville"))
  .orderBy(desc("stations")).show(20, false))

// ---------- 5. Plus courts chemins vers deux stations de référence (gares principales) ----------
val gares = vertices.filter { case (_, (_, _, zone, _)) => zone != null && zone.toLowerCase.contains("gare") }
val gareByCity = gares.map { case (vid, (sid, city, _, cap)) => (city, (vid, sid, cap)) }
val gareBest = gareByCity.reduceByKey((a, b) => if (a._3 >= b._3) a else b)
val garePerCity: Map[String, (Long, String)] =
  gareBest.map { case (city, (vid, sid, _)) => (city, (vid, sid)) }.collectAsMap().toMap
println(s"Gares principales par ville : $garePerCity")

val refCities = garePerCity.keys.toSeq.sorted.take(2)
val landmarks: Seq[VertexId] =
  if (refCities.size == 2) refCities.map(c => garePerCity(c)._1)
  else prOut.orderBy(desc("pagerank")).limit(2).collect().map(_.getAs[Long]("vid")).toSeq
println(s"Stations de référence (VertexId) : $landmarks")

val sp = timed("gx_shortest_paths") {
  val g = ShortestPaths.run(graph, landmarks)
  g.vertices.count()
  g
}
val spDF = sp.vertices.flatMap { case (v, m) => m.map { case (lm, d) => (v, lm, d) } }.toDF("vid", "landmark_vid", "hops")
val lmInfo = vInfo.select($"vid".as("landmark_vid"), $"station_id".as("landmark_station"))
val spOut = vInfo.select("vid", "station_id", "city").join(spDF, "vid").join(lmInfo, "landmark_vid").cache()
println("Distances (en trajets successifs) vers les stations de référence :")
(spOut.groupBy("city", "landmark_station")
  .agg(count("*").as("stations_atteignant"), round(avg("hops"), 2).as("hops_moy"), max("hops").as("hops_max"))
  .orderBy("city").show(20, false))

// ---------- 6. Export Gold ----------
val timingDF = timings.toSeq.toDF("name", "sec").withColumn("city", lit("ALL"))
val outs = Seq(
  gold(prOut,   "gx_pagerank",        s1 = "station_id", m1 = "pagerank", detail = "zone_type"),
  gold(degs,    "gx_degree",          s1 = "station_id", m1 = "in_deg",   m2 = "out_deg"),
  gold(degs,    "gx_weighted_degree", s1 = "station_id", m1 = "arrivees", m2 = "departs"),
  gold(ccOut,   "gx_component",       s1 = "station_id", m1 = "component", m2 = "comp_size"),
  gold(spOut,   "gx_shortest_path",   s1 = "station_id", s2 = "landmark_station", m1 = "hops"),
  gold(timingDF, "timing",            m1 = "sec", detail = "name")
)
val all = outs.reduce(_ unionByName _)
all.write.mode("overwrite").partitionBy("city", "result_type").parquet(OUT)

println("Résultats écrits dans " + OUT)
spark.read.parquet(OUT).groupBy("result_type").count().orderBy("result_type").show(false)
System.exit(0)
