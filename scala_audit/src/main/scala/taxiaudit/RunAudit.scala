package taxiaudit

import org.apache.spark.sql.SparkSession

/** Usage: spark-submit --class taxiaudit.RunAudit target/scala-2.12/taxi-data-audit_2.12-1.0.0.jar \
  *          <parquet path> <start date> <end date> <output dir>
  */
object RunAudit {
  def main(args: Array[String]): Unit = {
    require(args.length == 4, "args: <parquet path> <start YYYY-MM-DD> <end YYYY-MM-DD> <output dir>")
    val Array(path, start, end, out) = args

    val spark = SparkSession.builder.appName("taxi-data-audit").getOrCreate()
    val labeled = TripAudit.label(spark.read.parquet(path), start, end)
    val r = TripAudit.report(labeled)

    println(f"raw=${r.raw}%,d passed=${r.passed}%,d rejected=${r.rejected}%,d reconciles=${r.reconciles}")
    r.byReason.toSeq.sortBy(-_._2).foreach { case (k, v) => println(f"  $k%-24s $v%,d") }

    labeled.filter("reject_reason IS NOT NULL").write.mode("overwrite").parquet(s"$out/rejected")
    require(r.reconciles, "audit failed: raw != passed + rejected")
    spark.stop()
  }
}
