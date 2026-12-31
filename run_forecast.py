"""Forecast daily trips per pickup zone with Spark MLlib and compare with 'same day last week'.

    python run_forecast.py --start 2023-01-01 --end 2023-07-01
Writes results/demand_forecast.json
"""
import argparse
import glob
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "src"))
from run_analysis import get_spark  # noqa: E402
from taxi_analysis.clean import clean_trips  # noqa: E402
from taxi_analysis.forecast import train_and_evaluate, zone_day_features  # noqa: E402
from taxi_analysis.load import read_trips, read_weather  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data")
    p.add_argument("--start", default="2023-01-01")
    p.add_argument("--end", default="2023-07-01")
    p.add_argument("--test-days", type=int, default=28)
    p.add_argument("--val-days", type=int, default=28, help="validation window used to pick the tree depth")
    p.add_argument("--out", default="results")
    p.add_argument("--memory", default="6g")
    a = p.parse_args()

    spark = get_spark(a.memory)
    trip_files = sorted(glob.glob(str(Path(a.data) / "trips" / "*.parquet")))
    if not trip_files:
        sys.exit("No trip files in data/trips. Run download_data.py first.")
    trips = clean_trips(read_trips(spark, trip_files), a.start, a.end)
    weather = read_weather(spark, str(Path(a.data) / "weather_central_park.csv.gz"))
    feats = zone_day_features(trips, weather).cache()
    result = {"trips_used": trips.count(), **train_and_evaluate(feats, a.test_days, a.val_days)}
    Path(a.out).mkdir(exist_ok=True)
    (Path(a.out) / "demand_forecast.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
