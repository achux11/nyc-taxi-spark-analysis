package taxiaudit

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** Data audit for raw NYC taxi trips.
  *
  * The Python pipeline (src/taxi_analysis/clean.py) drops bad rows. This audit does the
  * opposite: it keeps every row, labels the first rule each bad row breaks, and checks that
  * raw = passed + rejected, so a row can never disappear without a reason.
  */
object TripAudit {

  val MaxDistanceMiles = 100.0
  val MinDurationMin   = 1.0
  val MaxDurationMin   = 180.0
  val MaxSpeedMph      = 80.0

  private val duration: Column =
    (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60.0

  /** Rules in the order they are checked. The first rule a row fails is its reject reason. */
  def rules(startDate: String, endDate: String): Seq[(String, Column)] = Seq(
    "missing_required_field" -> (
      col("tpep_pickup_datetime").isNull || col("tpep_dropoff_datetime").isNull ||
      col("trip_distance").isNull || col("PULocationID").isNull ||
      col("fare_amount").isNull || col("total_amount").isNull),
    "outside_month" -> (
      col("tpep_pickup_datetime") < lit(startDate).cast("timestamp") ||
      col("tpep_pickup_datetime") >= lit(endDate).cast("timestamp")),
    "bad_distance"   -> (col("trip_distance") <= 0 || col("trip_distance") > MaxDistanceMiles),
    "bad_duration"   -> (duration < MinDurationMin || duration > MaxDurationMin),
    "non_positive_fare" -> (col("fare_amount") <= 0 || col("total_amount") <= 0),
    "negative_tip"   -> (coalesce(col("tip_amount"), lit(0.0)) < 0),
    "impossible_speed" -> (col("trip_distance") / (duration / 60.0) > MaxSpeedMph)
  )

  /** Every raw row, with a reject_reason column (null when the row passes every rule). */
  def label(trips: DataFrame, startDate: String, endDate: String): DataFrame = {
    val reason = rules(startDate, endDate).foldRight(lit(null).cast("string")) {
      case ((name, failed), otherwise) => when(failed, lit(name)).otherwise(otherwise)
    }
    trips.withColumn("reject_reason", reason)
  }

  /** Row counts per reject reason, plus totals, as a small report. */
  case class AuditReport(raw: Long, passed: Long, rejected: Long, byReason: Map[String, Long]) {
    def reconciles: Boolean = raw == passed + rejected && rejected == byReason.values.sum
  }

  def report(labeled: DataFrame): AuditReport = {
    val byReason = labeled
      .filter(col("reject_reason").isNotNull)
      .groupBy("reject_reason").count()
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap
    val raw    = labeled.count()
    val passed = labeled.filter(col("reject_reason").isNull).count()
    AuditReport(raw, passed, raw - passed, byReason)
  }
}
