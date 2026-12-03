"""Shared Spark clustering utilities aligned with E:\\Tugas\\MahaData\\tubes."""
from __future__ import annotations

from functools import reduce
from pathlib import Path
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from sklearn.metrics import silhouette_score

from config import (
    HOURLY_COLLECTION,
    KMEANS_K,
    KMEANS_SEED,
    LOCATION_MAP,
    OUTPUT_DIR,
    PARQUET_DIR,
    PM25_REFERENCE_UG_M3,
    RAW_DATA_DIR,
    RAW_FILENAMES,
)
from spark_utils import read_mongo_collection, write_csv_folder, write_parquet_safe

PARAMETERS = ["pm1", "pm25", "um003", "temperature", "relativehumidity"]
PM_COLUMNS = ["pm1", "pm25", "um003"]


def load_hourly_from_raw_csv(spark, raw_dir: Path = RAW_DATA_DIR) -> DataFrame:
    """Read raw OpenAQ CSVs without timestamp auto-parsing and pivot to hourly wide rows."""
    frames: list[DataFrame] = []
    for loc_id, filename in RAW_FILENAMES.items():
        path = raw_dir / filename
        if not path.exists():
            raise FileNotFoundError(f"CSV mentah tidak ditemukan: {path}")
        # inferSchema=False preserves original local ISO-8601 strings before timezone conversion.
        frames.append(spark.read.csv(str(path), header=True, inferSchema=False))

    raw = reduce(lambda left, right: left.unionByName(right), frames)
    city_map = F.create_map(*[F.lit(x) for loc_id, meta in LOCATION_MAP.items() for x in (loc_id, meta["city"])])
    tz_map = F.create_map(*[F.lit(x) for loc_id, meta in LOCATION_MAP.items() for x in (loc_id, meta["timezone"])])

    selected = (
        raw.withColumn("location_id", F.col("location_id").cast("string"))
        .withColumn("parameter", F.lower(F.col("parameter")))
        .filter(F.col("parameter").isin(PARAMETERS))
        .withColumn("value", F.col("value").cast("double"))
        .filter(F.col("value").isNotNull() & (F.col("value") >= 0))
        .withColumn("city", city_map[F.col("location_id")])
        .withColumn("timezone", tz_map[F.col("location_id")])
        .filter(F.col("city").isNotNull())
        .withColumn(
            "timestamp_local",
            F.regexp_extract(
                F.col("datetime_from_local"),
                r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})",
                1,
            ),
        )
        .filter(F.col("timestamp_local") != "")
        .withColumn("local_date", F.substring("timestamp_local", 1, 10))
        .withColumn("local_hour", F.substring("timestamp_local", 12, 2).cast("int"))
        .dropDuplicates(["location_id", "sensor_id", "parameter", "datetime_from_utc"])
    )

    return (
        selected.groupBy("location_id", "city", "timezone", "timestamp_local", "local_date", "local_hour")
        .pivot("parameter", PARAMETERS)
        .agg(F.avg("value"))
        .withColumn("record_key", F.concat_ws("|", "location_id", "timestamp_local"))
    )


def load_hourly_data(spark, source: str = "mongodb") -> DataFrame:
    """Load Silver hourly observations from MongoDB, Parquet, or raw OpenAQ CSVs."""
    hourly_parquet = PARQUET_DIR / "hourly"
    if source == "auto":
        has_parquet = hourly_parquet.exists() and any(hourly_parquet.glob("*.parquet"))
        source = "parquet" if has_parquet else "csv"

    if source == "mongodb":
        return read_mongo_collection(spark, HOURLY_COLLECTION)
    if source == "parquet":
        pq_files = [str(p) for p in sorted(hourly_parquet.glob("*.parquet"))]
        if pq_files:
            try:
                return spark.read.parquet(*pq_files)
            except Exception:
                pass
        csv_files = [str(p) for p in sorted((OUTPUT_DIR / "dashboard" / "hourly").glob("part-*.csv"))]
        if csv_files:
            df = spark.read.csv(csv_files, header=True, inferSchema=False)
            df = df.withColumn("local_hour", F.col("local_hour").cast("int"))
            for col in PARAMETERS:
                df = df.withColumn(col, F.col(col).cast("double"))
            return df
        return load_hourly_from_raw_csv(spark)
    if source == "csv":
        return load_hourly_from_raw_csv(spark)
    raise ValueError(f"Sumber data tidak dikenal: {source}")


def prepare_log_features(df: DataFrame) -> DataFrame:
    """Filter valid non-negative PM rows and add log1p features (tubes convention)."""
    return (
        df.dropna(subset=PM_COLUMNS)
        .filter((F.col("pm1") >= 0) & (F.col("pm25") >= 0) & (F.col("um003") >= 0))
        .withColumn("pm1_log", F.log1p("pm1"))
        .withColumn("pm25_log", F.log1p("pm25"))
        .withColumn("um003_log", F.log1p("um003"))
    )


def build_kmeans_pipeline(features: list[str], k: int = KMEANS_K, seed: int = KMEANS_SEED) -> Pipeline:
    """Create VectorAssembler -> StandardScaler(withMean, withStd) -> KMeans pipeline."""
    assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip")
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True)
    kmeans = KMeans(k=k, seed=seed, featuresCol="scaled_features", predictionCol="prediction")
    return Pipeline(stages=[assembler, scaler, kmeans])


def compute_silhouettes(
    pred_df: DataFrame,
    features_col: str = "scaled_features",
    pred_col: str = "prediction",
    sample_limit: int = 10000,
) -> tuple[float | None, float | None]:
    """Compute Euclidean silhouette (scikit-learn) and Spark squared-Euclidean silhouette."""
    sample = (
        pred_df.select(vector_to_array(features_col).alias("features"), pred_col)
        .limit(sample_limit)
        .toPandas()
    )
    sil_euclidean: float | None = None
    n_labels = sample[pred_col].nunique() if not sample.empty else 0
    if len(sample) >= 3 and 2 <= n_labels < len(sample):
        sil_euclidean = float(
            silhouette_score(sample["features"].tolist(), sample[pred_col].tolist(), metric="euclidean")
        )

    sil_sq_spark: float | None = None
    try:
        evaluator = ClusteringEvaluator(
            featuresCol=features_col,
            predictionCol=pred_col,
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )
        sil_sq_spark = float(evaluator.evaluate(pred_df))
    except Exception:
        pass
    return sil_euclidean, sil_sq_spark


def canonicalize_cluster_ids(pred_df: DataFrame) -> DataFrame:
    """Re-index clusters by descending mean_pm25 so Cluster 0 is always higher pollution."""
    ranked = (
        pred_df.groupBy("prediction")
        .agg(F.avg("pm25").alias("_mean_pm25"))
        .orderBy(F.desc("_mean_pm25"), F.asc("prediction"))
        .collect()
    )
    mapping = {int(row["prediction"]): idx for idx, row in enumerate(ranked)}
    if any(old_id != new_id for old_id, new_id in mapping.items()):
        map_expr = F.create_map(*[F.lit(x) for pair in mapping.items() for x in pair])
        pred_df = pred_df.withColumn("prediction", map_expr[F.col("prediction")])
    return pred_df.withColumn("cluster_label", F.concat(F.lit("Cluster "), F.col("prediction").cast("string")))


def summarize_clusters(clustered_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Compute cluster PM profiles and per-city percentage distributions."""
    profile = (
        clustered_df.groupBy("prediction", "cluster_label")
        .agg(
            F.count("*").alias("observations"),
            F.round(F.avg("pm1"), 2).alias("mean_pm1"),
            F.round(F.avg("pm25"), 2).alias("mean_pm25"),
            F.round(F.avg("um003"), 2).alias("mean_um003"),
            F.round(F.expr("percentile_approx(pm25, 0.5)"), 2).alias("median_pm25"),
        )
        .orderBy("prediction")
    )

    city_dist = clustered_df.groupBy("city", "prediction", "cluster_label").agg(
        F.count("*").alias("observations")
    )
    city_win = Window.partitionBy("city")
    city_dist = (
        city_dist.withColumn("city_total", F.sum("observations").over(city_win))
        .withColumn("percentage", F.round(100 * F.col("observations") / F.col("city_total"), 2))
        .drop("city_total")
        .orderBy("city", "prediction")
    )
    return profile, city_dist


def export_hourly_dashboard_csvs(hourly_df: DataFrame) -> None:
    """Write Silver Parquet and hourly dashboard CSVs when running standalone from raw CSVs."""
    write_parquet_safe(hourly_df, PARQUET_DIR / "hourly")
    write_csv_folder(hourly_df, OUTPUT_DIR / "dashboard" / "hourly")

    summary = (
        hourly_df.groupBy("city")
        .agg(
            F.count("*").alias("hourly_rows"),
            F.round(F.avg("pm25"), 2).alias("mean_pm25"),
            F.round(F.expr("percentile_approx(pm25, 0.5)"), 2).alias("median_pm25"),
            F.round(
                100.0 * F.avg(F.when(F.col("pm25") > PM25_REFERENCE_UG_M3, 1.0).otherwise(0.0)),
                2,
            ).alias("pct_hourly_above_55"),
        )
        .orderBy("city")
    )
    quality = (
        hourly_df.groupBy("city")
        .agg(
            F.count("*").alias("hourly_rows"),
            *[
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"missing_{c}")
                for c in PM_COLUMNS
            ],
        )
        .orderBy("city")
    )
    write_csv_folder(summary, OUTPUT_DIR / "dashboard" / "city_summary")
    write_csv_folder(quality, OUTPUT_DIR / "dashboard" / "data_quality")
