"""Forecast daily taxi demand per pickup zone with Spark MLlib.

Question: how many trips will each zone get tomorrow? A dispatcher (or a delivery network planning
capacity) needs this per location, not just citywide.

Model: an MLlib Pipeline (StringIndexer -> OneHotEncoder -> VectorAssembler -> GBTRegressor) trained on
zone, day of week, weather, and the zone's own recent history (same day last week and the average of the
previous 7 days). It is compared with the usual "same day last week" (seasonal naive) forecast.

The split is by time: the model trains on earlier days and is scored on the last days it never saw.
Metric: WAPE = sum(|actual - forecast|) / sum(actual), the share of trips the forecast gets wrong.
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, Window, functions as F

FEATURES = ["dow", "is_weekend", "prcp_mm", "tmax_c", "snow_mm", "lag1", "lag7", "lag14", "avg_prev7"]


def zone_day_features(trips: DataFrame, weather: DataFrame, min_avg_trips: float = 20.0) -> DataFrame:
    """One row per (zone, day) with demand, calendar, weather and lag features.

    Days a zone had no trips are filled with 0 so lags line up. Only zones averaging at least
    `min_avg_trips` per day are kept: tiny zones make percentage errors meaningless.
    """
    daily = trips.groupBy(F.col("pu_location_id").alias("zone"), "trip_date").agg(F.count("*").alias("trips"))
    zones = daily.groupBy("zone").agg(F.avg("trips").alias("avg")).filter(F.col("avg") >= min_avg_trips).select("zone")
    days = daily.select("trip_date").distinct()
    grid = zones.crossJoin(days)                                   # every kept zone x every day
    df = (grid.join(daily, ["zone", "trip_date"], "left").fillna({"trips": 0})
              .withColumn("day_num", F.datediff("trip_date", F.lit("2000-01-01"))))

    w7 = Window.partitionBy("zone").orderBy("day_num").rangeBetween(-7, -1)
    df = df.withColumn("avg_prev7", F.avg("trips").over(w7))
    for k in (1, 7, 14):                                           # trips k days earlier, same zone
        lag = df.select("zone", (F.col("day_num") + k).alias("day_num"), F.col("trips").alias(f"lag{k}"))
        df = df.join(lag, ["zone", "day_num"], "left")
    df = (df
            .join(weather.withColumnRenamed("date", "trip_date"), "trip_date", "left")
            .withColumn("dow", F.dayofweek("trip_date").cast("double"))
            .withColumn("is_weekend", F.col("dow").isin(1.0, 7.0).cast("double"))
            .withColumn("zone_str", F.col("zone").cast("string"))
            .fillna({"prcp_mm": 0.0, "snow_mm": 0.0})
            .dropna(subset=["lag1", "lag7", "lag14", "avg_prev7", "tmax_c"])
            .filter(F.col("avg_prev7") > 0)
            # relative target: today vs. the zone's own recent average, so big and small zones share one scale
            .withColumn("ratio", F.col("trips") / F.col("avg_prev7")))
    for k in (1, 7, 14):
        df = df.withColumn(f"lag{k}", F.col(f"lag{k}") / F.col("avg_prev7"))   # lags on the same relative scale
    return df


def build_pipeline(max_depth: int = 4, max_iter: int = 60, seed: int = 42) -> Pipeline:
    """MLlib pipeline predicting the ratio of today's trips to the zone's 7-day average."""
    return Pipeline(stages=[
        StringIndexer(inputCol="zone_str", outputCol="zone_idx", handleInvalid="keep"),
        OneHotEncoder(inputCols=["zone_idx"], outputCols=["zone_vec"]),
        VectorAssembler(inputCols=["zone_vec"] + FEATURES, outputCol="features"),
        GBTRegressor(featuresCol="features", labelCol="ratio", maxIter=max_iter, maxDepth=max_depth,
                     stepSize=0.1, seed=seed),
    ])


def score(model, df: DataFrame) -> DataFrame:
    """Convert the predicted ratio back to trips; 'naive' is the same day last week."""
    return (model.transform(df)
            .withColumn("forecast", F.greatest(F.col("prediction") * F.col("avg_prev7"), F.lit(0.0)))
            .withColumn("naive", F.col("lag7") * F.col("avg_prev7")))


def wape(df: DataFrame, pred_col: str) -> float:
    r = df.agg(F.sum(F.abs(F.col("trips") - F.col(pred_col))).alias("err"), F.sum("trips").alias("tot")).first()
    return float(r["err"] / r["tot"]) if r["tot"] else float("nan")


def train_and_evaluate(features: DataFrame, test_days: int = 28, val_days: int = 28) -> dict:
    """Pick the tree depth on a validation window, then score the untouched test window once.

    | train ............ | validation (val_days) | test (test_days) |
    """
    last = features.agg(F.max("trip_date")).first()[0]
    test_start = F.date_sub(F.lit(last), test_days - 1)
    val_start = F.date_sub(F.lit(last), test_days + val_days - 1)
    train = features.filter(F.col("trip_date") < val_start)
    val = features.filter((F.col("trip_date") >= val_start) & (F.col("trip_date") < test_start))
    test = features.filter(F.col("trip_date") >= test_start)

    val_wape = {d: wape(score(build_pipeline(max_depth=d).fit(train), val), "forecast") for d in (3, 4, 6)}
    best = min(val_wape, key=val_wape.get)
    model = build_pipeline(max_depth=best).fit(train.unionByName(val))    # refit on all pre-test days
    scored = score(model, test)
    w_model, w_naive = wape(scored, "forecast"), wape(scored, "naive")
    return {
        "zones": features.select("zone").distinct().count(),
        "train_rows": train.count(), "val_rows": val.count(), "test_rows": test.count(), "test_days": test_days,
        "validation_wape_by_depth": {str(k): round(v, 4) for k, v in val_wape.items()}, "chosen_depth": best,
        "wape_gbt": round(w_model, 4), "wape_same_day_last_week": round(w_naive, 4),
        "error_reduction_vs_naive": round(1 - w_model / w_naive, 4) if w_naive else None,
    }
