"""Evaluate clustering scenarios A-F with chronological holdout, then refit B.

- Chronological 80/20 split is performed separately per city.
- VectorAssembler + StandardScaler + KMeans are fitted on training rows only.
- Euclidean silhouette is computed on held-out test rows using scikit-learn.
- Spark ClusteringEvaluator's squared-Euclidean value is saved separately.
- ARI is used as partition agreement against Scenario A on the same test rows,
  not as supervised accuracy.
- After evaluation, Scenario B is refitted on all real observations for dashboard labels.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import pandas as pd
from sklearn.metrics import adjusted_rand_score, silhouette_score
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.functions import vector_to_array

from config import (
    HOURLY_COLLECTION, CLUSTERED_COLLECTION, OUTPUT_DIR, PARQUET_DIR,
    MODEL_DIR, FEATURE_SCENARIOS, KMEANS_K, KMEANS_SEED, TRAIN_FRACTION,
)
from spark_utils import create_spark, read_mongo_collection, write_mongo_collection, write_csv_folder


def add_log_features(df):
    return (
        df.withColumn("pm1_log", F.log1p("pm1"))
          .withColumn("pm25_log", F.log1p("pm25"))
          .withColumn("um003_log", F.log1p("um003"))
    )


def chronological_split(df):
    # Preserve temporal ordering within each city instead of randomly mixing hours.
    win = Window.partitionBy("city").orderBy("timestamp_local")
    city_win = Window.partitionBy("city")
    ranked = (
        df.withColumn("_row_num", F.row_number().over(win))
          .withColumn("_city_count", F.count("*").over(city_win))
          .withColumn("_train_cutoff", F.floor(F.col("_city_count") * F.lit(TRAIN_FRACTION)))
    )
    train = ranked.filter(F.col("_row_num") <= F.col("_train_cutoff")).drop("_row_num", "_city_count", "_train_cutoff")
    test = ranked.filter(F.col("_row_num") > F.col("_train_cutoff")).drop("_row_num", "_city_count", "_train_cutoff")
    return train, test


def make_pipeline(features: list[str], k: int = KMEANS_K):
    assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip")
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True)
    kmeans = KMeans(k=k, seed=KMEANS_SEED, featuresCol="scaled_features", predictionCol="prediction")
    return Pipeline(stages=[assembler, scaler, kmeans])


def evaluate_euclidean(test_predictions, sample_limit: int = 10000):
    sample = (
        test_predictions.select(vector_to_array("scaled_features").alias("features"), "prediction")
        .limit(sample_limit)
        .toPandas()
    )
    if len(sample) < 3 or sample["prediction"].nunique() < 2 or sample["prediction"].nunique() >= len(sample):
        return None, sample
    score = silhouette_score(sample["features"].tolist(), sample["prediction"].tolist(), metric="euclidean")
    return float(score), sample


def export_pd(df: pd.DataFrame, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", default=None)
    parser.add_argument("--k", type=int, default=KMEANS_K)
    args = parser.parse_args()

    spark = create_spark("OpenAQ-KMeans-Train-Test", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        base = read_mongo_collection(spark, HOURLY_COLLECTION)
        data = (
            base.dropna(subset=["pm1", "pm25", "um003"])
                .filter((F.col("pm1") >= 0) & (F.col("pm25") >= 0) & (F.col("um003") >= 0))
        )
        data = add_log_features(data).cache()
        total = data.count()
        if total < 30:
            raise RuntimeError(f"Data valid hanya {total} baris; terlalu sedikit untuk split dan evaluasi.")

        train, test = chronological_split(data)
        train_count, test_count = train.count(), test.count()
        print(f"Total valid={total}; train={train_count}; test={test_count}")

        metric_rows = []
        test_labels_by_model = {}
        for scenario, features in FEATURE_SCENARIOS.items():
            pipeline_model = make_pipeline(features, args.k).fit(train)
            test_pred = pipeline_model.transform(test).cache()
            kmeans_model = pipeline_model.stages[-1]
            euclidean, sample = evaluate_euclidean(test_pred)
            spark_silhouette = None
            try:
                evaluator = ClusteringEvaluator(
                    featuresCol="scaled_features", predictionCol="prediction",
                    metricName="silhouette", distanceMeasure="squaredEuclidean",
                )
                spark_silhouette = float(evaluator.evaluate(test_pred))
            except Exception as exc:
                print(f"Spark silhouette tidak tersedia untuk {scenario}: {exc}")

            labels = test_pred.select("record_key", "prediction").toPandas()
            test_labels_by_model[scenario] = labels
            metric_rows.append({
                "scenario": scenario,
                "features": ", ".join(features),
                "k": args.k,
                "train_rows": train_count,
                "test_rows": test_count,
                "wssse_train": float(kmeans_model.summary.trainingCost),
                "silhouette_euclidean_test": euclidean,
                "silhouette_squared_euclidean_test_spark": spark_silhouette,
                "ari_vs_A_test": None,
                "metric_note": "ARI adalah kesepakatan partisi terhadap A, bukan accuracy; WSSSE lintas dimensi fitur tidak dibandingkan langsung.",
            })
            test_pred.unpersist()

        # Compute ARI on the common held-out observations (labels are cluster IDs).
        a_labels = test_labels_by_model["A"].sort_values("record_key")["prediction"].tolist()
        for row in metric_rows:
            scenario = row["scenario"]
            labels = test_labels_by_model[scenario].sort_values("record_key")["prediction"].tolist()
            row["ari_vs_A_test"] = float(adjusted_rand_score(a_labels, labels))

        metrics_df = pd.DataFrame(metric_rows)
        export_pd(metrics_df, OUTPUT_DIR / "dashboard" / "cluster_metrics_train_test.csv")
        print("=== METRIK HOLDOUT A-F ===")
        print(metrics_df.to_string(index=False))

        # Refit the agreed baseline Scenario B on all actual data for descriptive dashboard clusters.
        full_model = make_pipeline(FEATURE_SCENARIOS["B"], args.k).fit(data)
        final_clusters = (
            full_model.transform(data)
            .withColumn("cluster_label", F.concat(F.lit("Cluster "), F.col("prediction").cast("string")))
            .select(
                "record_key", "location_id", "city", "timezone", "timestamp_local", "local_date", "local_hour",
                "pm1", "pm25", "um003", "pm1_log", "pm25_log", "um003_log",
                "prediction", "cluster_label",
            )
        )

        profile = final_clusters.groupBy("prediction", "cluster_label").agg(
            F.count("*").alias("observations"),
            F.round(F.avg("pm1"), 2).alias("mean_pm1"),
            F.round(F.avg("pm25"), 2).alias("mean_pm25"),
            F.round(F.avg("um003"), 2).alias("mean_um003"),
            F.round(F.expr("percentile_approx(pm25, 0.5)"), 2).alias("median_pm25"),
        ).orderBy("prediction")

        city_dist = final_clusters.groupBy("city", "prediction", "cluster_label").agg(
            F.count("*").alias("observations")
        )
        city_window = Window.partitionBy("city")
        city_dist = (
            city_dist.withColumn("city_total", F.sum("observations").over(city_window))
                     .withColumn("percentage", F.round(100 * F.col("observations") / F.col("city_total"), 2))
                     .drop("city_total")
                     .orderBy("city", "prediction")
        )

        write_mongo_collection(final_clusters, CLUSTERED_COLLECTION, mode="overwrite")
        parquet_path = PARQUET_DIR / "clustered"
        parquet_path.parent.mkdir(parents=True, exist_ok=True)
        final_clusters.write.mode("overwrite").parquet(str(parquet_path))
        write_csv_folder(final_clusters, OUTPUT_DIR / "dashboard" / "clustered")
        write_csv_folder(profile, OUTPUT_DIR / "dashboard" / "cluster_profile")
        write_csv_folder(city_dist, OUTPUT_DIR / "dashboard" / "cluster_city_distribution")

        MODEL_DIR.parent.mkdir(parents=True, exist_ok=True)
        full_model.write().overwrite().save(str(MODEL_DIR))
        profile.show(truncate=False)
        city_dist.show(truncate=False)
        print(f"Model B full-data saved: {MODEL_DIR}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
