"""Evaluate K-Means scenarios A-F (tubes sweep + chronological holdout), then refit Model B."""
from __future__ import annotations

import argparse
from pathlib import Path
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F
from sklearn.metrics import adjusted_rand_score

from clustering_core import (
    build_kmeans_pipeline,
    canonicalize_cluster_ids,
    compute_silhouettes,
    export_hourly_dashboard_csvs,
    load_hourly_data,
    prepare_log_features,
    summarize_clusters,
)
from config import (
    CLUSTERED_COLLECTION,
    FEATURE_SCENARIOS,
    KMEANS_K,
    MODEL_DIR,
    OUTPUT_DIR,
    PARQUET_DIR,
    TRAIN_FRACTION,
)
from spark_utils import (
    _can_use_hadoop_write,
    create_spark,
    write_csv_folder,
    write_mongo_collection,
    write_parquet_safe,
)


def chronological_split(df):
    """Split earliest 80% per city for training and latest 20% for test."""
    win = Window.partitionBy("city").orderBy("timestamp_local")
    city_win = Window.partitionBy("city")
    ranked = (
        df.withColumn("_row_num", F.row_number().over(win))
        .withColumn("_city_count", F.count("*").over(city_win))
        .withColumn("_train_cutoff", F.floor(F.col("_city_count") * F.lit(TRAIN_FRACTION)))
    )
    drop_cols = ("_row_num", "_city_count", "_train_cutoff")
    train = ranked.filter(F.col("_row_num") <= F.col("_train_cutoff")).drop(*drop_cols)
    test = ranked.filter(F.col("_row_num") > F.col("_train_cutoff")).drop(*drop_cols)
    return train, test


def run_k_sweep(data) -> tuple[pd.DataFrame, float]:
    """Reproduce in-sample k=2..6 sweep for Model A & B from E:\\Tugas\\MahaData\\tubes."""
    rows = []
    labels_k2: dict[str, pd.DataFrame] = {}
    for scenario in ("A", "B"):
        features = FEATURE_SCENARIOS[scenario]
        for k in range(2, 7):
            model = build_kmeans_pipeline(features, k).fit(data)
            pred = model.transform(data).cache()
            sil_euc, sil_sq = compute_silhouettes(pred)
            rows.append({
                "scenario": scenario,
                "k": k,
                "wssse": round(float(model.stages[-1].summary.trainingCost), 2),
                "silhouette_sq_spark": round(sil_sq, 4) if sil_sq is not None else None,
                "silhouette_euclidean": round(sil_euc, 4) if sil_euc is not None else None,
            })
            if k == 2:
                labels_k2[scenario] = pred.select("record_key", "prediction").toPandas().sort_values("record_key")
            pred.unpersist()

    ari_ab = float(adjusted_rand_score(labels_k2["A"]["prediction"], labels_k2["B"]["prediction"]))
    return pd.DataFrame(rows), round(ari_ab, 4)


def run_holdout_scenarios(train, test, train_count: int, test_count: int, k: int) -> pd.DataFrame:
    """Evaluate scenarios A-F on chronological 80/20 holdout without leakage."""
    rows = []
    test_labels: dict[str, pd.DataFrame] = {}
    for scenario, features in FEATURE_SCENARIOS.items():
        model = build_kmeans_pipeline(features, k).fit(train)
        test_pred = model.transform(test).cache()
        sil_euc, sil_sq = compute_silhouettes(test_pred)
        test_labels[scenario] = test_pred.select("record_key", "prediction").toPandas().sort_values("record_key")
        rows.append({
            "scenario": scenario,
            "features": ", ".join(features),
            "k": k,
            "train_rows": train_count,
            "test_rows": test_count,
            "wssse_train": float(model.stages[-1].summary.trainingCost),
            "silhouette_euclidean_test": sil_euc,
            "silhouette_squared_euclidean_test_spark": sil_sq,
            "ari_vs_A_test": None,
            "metric_note": "ARI adalah kesepakatan partisi terhadap A, bukan accuracy; WSSSE lintas dimensi fitur tidak dibandingkan langsung.",
        })
        test_pred.unpersist()

    ref_labels = test_labels["A"]["prediction"].tolist()
    for row in rows:
        row["ari_vs_A_test"] = float(adjusted_rand_score(ref_labels, test_labels[row["scenario"]]["prediction"].tolist()))
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="K-Means evaluation (tubes k-sweep + holdout) and Model B refit")
    parser.add_argument("--master", default=None)
    parser.add_argument("--k", type=int, default=KMEANS_K)
    parser.add_argument("--source", choices=["mongodb", "parquet", "csv"], default="mongodb")
    parser.add_argument("--skip-mongo-write", action="store_true")
    args = parser.parse_args()

    use_mongo = args.source == "mongodb"
    spark = create_spark("OpenAQ-KMeans-Train-Test", master=args.master, use_mongo=use_mongo)
    spark.sparkContext.setLogLevel("WARN")
    try:
        base = load_hourly_data(spark, source=args.source)
        if args.source == "csv":
            export_hourly_dashboard_csvs(base)

        data = prepare_log_features(base).cache()
        total = data.count()
        if total < 30:
            raise RuntimeError(f"Data valid hanya {total} baris; terlalu sedikit untuk split dan evaluasi.")

        sweep_df, ari_ab = run_k_sweep(data)
        sweep_path = OUTPUT_DIR / "dashboard" / "cluster_metrics_k_sweep.csv"
        sweep_path.parent.mkdir(parents=True, exist_ok=True)
        sweep_df.to_csv(sweep_path, index=False)
        print(f"=== K-SWEEP IN-SAMPLE (tubes Model A & B, ARI A vs B k=2 = {ari_ab}) ===")
        print(sweep_df.to_string(index=False))

        train, test = chronological_split(data)
        train_count, test_count = train.count(), test.count()
        print(f"\nTotal valid={total}; train={train_count}; test={test_count}")

        metrics_df = run_holdout_scenarios(train, test, train_count, test_count, args.k)
        metrics_df.to_csv(OUTPUT_DIR / "dashboard" / "cluster_metrics_train_test.csv", index=False)
        print("\n=== METRIK HOLDOUT A-F ===")
        print(metrics_df.to_string(index=False))

        full_model = build_kmeans_pipeline(FEATURE_SCENARIOS["B"], args.k).fit(data)
        final_clusters = canonicalize_cluster_ids(full_model.transform(data)).select(
            "record_key", "location_id", "city", "timezone", "timestamp_local", "local_date", "local_hour",
            "pm1", "pm25", "um003", "pm1_log", "pm25_log", "um003_log",
            "prediction", "cluster_label",
        )
        profile, city_dist = summarize_clusters(final_clusters)

        if use_mongo and not args.skip_mongo_write:
            write_mongo_collection(final_clusters, CLUSTERED_COLLECTION, mode="overwrite")
        write_parquet_safe(final_clusters, PARQUET_DIR / "clustered")
        write_csv_folder(final_clusters, OUTPUT_DIR / "dashboard" / "clustered")
        write_csv_folder(profile, OUTPUT_DIR / "dashboard" / "cluster_profile")
        write_csv_folder(city_dist, OUTPUT_DIR / "dashboard" / "cluster_city_distribution")

        if _can_use_hadoop_write():
            try:
                MODEL_DIR.parent.mkdir(parents=True, exist_ok=True)
                full_model.write().overwrite().save(str(MODEL_DIR))
                print(f"Model B full-data saved: {MODEL_DIR}")
            except Exception as exc:
                print(f"Catatan: penyimpanan Spark PipelineModel dilewati: {exc}")
        else:
            print("Catatan: penyimpanan Spark PipelineModel dilewati (Hadoop/winutils tidak aktif pada Windows).")

        profile.show(truncate=False)
        city_dist.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
