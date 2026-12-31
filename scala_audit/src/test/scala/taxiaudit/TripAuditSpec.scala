package taxiaudit

import java.sql.Timestamp
import java.time.LocalDateTime

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Top level, so Spark can build an encoder for it. */
case class Trip(tpep_pickup_datetime: Timestamp, tpep_dropoff_datetime: Timestamp,
                trip_distance: java.lang.Double, PULocationID: java.lang.Integer,
                fare_amount: java.lang.Double, tip_amount: java.lang.Double,
                total_amount: java.lang.Double)

class TripAuditSpec extends AnyFunSuite with BeforeAndAfterAll {

  private lazy val spark = SparkSession.builder
    .master("local[1]").appName("audit-tests")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private def trip(day: Int, minutes: Int, miles: Double, fare: Double = 10.0,
                   tip: Double = 2.0, total: Double = 15.0): Trip = {
    val start = LocalDateTime.of(2023, 1, day, 10, 0)
    Trip(Timestamp.valueOf(start), Timestamp.valueOf(start.plusMinutes(minutes)),
      miles, 1, fare, tip, total)
  }

  private def audit(rows: Seq[Trip]) = {
    import spark.implicits._
    val labeled = TripAudit.label(rows.toDF(), "2023-01-01", "2023-02-01")
    (labeled, TripAudit.report(labeled))
  }

  test("each bad row gets the first rule it breaks") {
    val rows = Seq(
      trip(2, 20, 5.0),                // good
      trip(2, 20, 0.0),                // zero distance
      trip(2, 20, 5.0, fare = -3.0),   // negative fare
      trip(2, 0, 5.0),                 // under 1 minute
      trip(2, 5, 50.0),                // 600 mph
      trip(2, 20, 5.0, tip = -1.0),    // negative tip
      trip(2, 20, 5.0).copy(fare_amount = null) // missing fare
    )
    val (_, r) = audit(rows)
    assert(r.passed == 1)
    assert(r.byReason == Map(
      "bad_distance" -> 1L, "non_positive_fare" -> 1L, "bad_duration" -> 1L,
      "impossible_speed" -> 1L, "negative_tip" -> 1L, "missing_required_field" -> 1L))
  }

  test("trips filed under the wrong month are rejected") {
    val march = trip(2, 20, 5.0).copy(
      tpep_pickup_datetime = Timestamp.valueOf(LocalDateTime.of(2023, 3, 2, 10, 0)),
      tpep_dropoff_datetime = Timestamp.valueOf(LocalDateTime.of(2023, 3, 2, 10, 20)))
    val (_, r) = audit(Seq(march))
    assert(r.byReason == Map("outside_month" -> 1L))
  }

  test("raw always equals passed plus rejected") {
    val rows = Seq(trip(2, 20, 5.0), trip(3, 30, 8.0), trip(4, 20, 0.0), trip(5, 2, 9.0))
    val (labeled, r) = audit(rows)
    assert(r.raw == 4 && r.passed == 2 && r.rejected == 2)
    assert(r.reconciles)
    assert(labeled.count() == rows.size) // the audit never drops a row
  }
}
