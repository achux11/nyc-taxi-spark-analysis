"""MLlib demand forecast on small hand-made data (weekly pattern + rain effect)."""
import random
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))
from taxi_analysis.forecast import train_and_evaluate, zone_day_features  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("forecast-tests")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate())
    yield s


def make_data(spark, days=110):
    rng = random.Random(0)
    start = date(2023, 1, 1)
    trips, weather = [], []
    for d in range(days):
        day = start + timedelta(days=d)
        rain = 12.0 if d % 9 == 0 else 0.0
        weather.append((day, 5.0 + d % 10, 0.0, rain, 0.0, 3.0))
        for zone, base in ((1, 60), (2, 35), (3, 25), (4, 1)):      # zone 4 is too small and is dropped
            weekly = 1.3 if day.weekday() in (4, 5) else 1.0
            n = int(base * weekly * (1.15 if rain else 1.0) + rng.randint(-3, 3))
            trips += [(day, zone)] * max(n, 0)
    t = spark.createDataFrame(trips, "trip_date date, pu_location_id int")
    w = spark.createDataFrame(weather, "date date, tmax_c double, tmin_c double, prcp_mm double, snow_mm double, wind_ms double")
    return t, w


def test_features_have_lags_and_drop_tiny_zones(spark):
    t, w = make_data(spark)
    f = zone_day_features(t, w)
    assert sorted(r.zone for r in f.select("zone").distinct().collect()) == [1, 2, 3]
    row = f.filter("zone = 1").orderBy("trip_date").first()
    assert row.lag14 is not None and row.avg_prev7 > 0 and row.ratio > 0        # first 14 days dropped: no history yet


def test_mllib_forecast_beats_same_day_last_week(spark):
    t, w = make_data(spark)
    r = train_and_evaluate(zone_day_features(t, w), test_days=14, val_days=14)
    assert r["zones"] == 3 and r["test_rows"] == 3 * 14
    assert r["wape_gbt"] < r["wape_same_day_last_week"]             # weather + weekly pattern are learnable
