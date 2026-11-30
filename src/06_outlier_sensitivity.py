"""Outlier sensitivity analysis adapted from references/_cek_outlier.py.

Compares K-Means clustering on:
1. Original actual data (asli)
2. Pooled IQR-cleaned data (pooled)
3. Per-city IQR-cleaned data (perkota)

Evaluates both Model A (pm1_log, pm25_log, um003_log, matching the original
reference script) and baseline candidate Model B (pm1_log, um003_log) without
modifying raw data, Silver/Gold collections, or the reference files.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import pandas as pd
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.functions import vector_to_array
from sklearn.metrics import adjusted_rand_score, silhouette_score

from config import FEATURE_SCENARIOS, HOURLY_COLLECTION, KMEANS_SEED, OUTPUT_DIR, PARQUET_DIR
from spark_utils import create_spark, read_mongo_collection

OUT_DIR = OUTPUT_DIR / "outlier_sensitivity"


def compute_iqr_masks(pdf: pd.DataFrame, cols: list[str]) -> tuple[pd.Series, pd.Series]:
    mask_pool = pd.Series(True, index=pdf.index)
    for col in cols:
        q1, q3 = pdf[col].quantile([0.25, 0.75])
        iqr = q3 - q1
        mask_pool &= (pdf[col] >= q1 - 1.5 * iqr) & (pdf[col] <= q3 + 1.5 * iqr)

    mask_city = pd.Series(True, index=pdf.index)
    for col in cols:
        q = pdf.groupby("city")[col].quantile([0.25, 0.75]).unstack()
        iqr = q[0.75] - q[0.25]
        lo = q[0.25] - 1.5 * iqr
        hi = q[0.75] + 1.5 * iqr
        mask_city &= (pdf[col] >= pdf["city"].map(lo)) & (pdf[col] <= pdf["city"].map(hi))

    return mask_pool, mask_city


def run_for_scenario(data, pdf: pd.DataFrame, scenario: str, features: list[str], k_values: list[int]):
    mask_pool, mask_city = compute_iqr_masks(pdf, features)
    subsets = {
        "asli": pdf["record_key"].tolist(),
        "pooled": pdf.loc[mask_pool, "record_key"].tolist(),
        "perkota": pdf.loc[mask_city, "record_key"].tolist(),
    }

    dropped_rows = []
    for variant, mask in [("pooled", mask_pool), ("perkota", mask_city)]:
        dropped_total = int((~mask).sum())
        per_city = pdf.loc[~mask, "city"].value_counts().to_dict()
        dropped_rows.append({
            "scenario": scenario,
            "variant": variant,
            "initial_rows": len(pdf),
            "dropped_total": dropped_total,
            "retained_rows": int(mask.sum()),
            "dropped_Bali": int(per_city.get("Bali", 0)),
            "dropped_Jakarta": int(per_city.get("Jakarta", 0)),
            "dropped_Medan": int(per_city.get("Medan", 0)),
        })

    metric_rows = []
    pred_k2 = {}
    feat_k2 = {}

    for variant, keys in subsets.items():
        df_sub = data.filter(F.col("record_key").isin(keys)).cache()
        assembler = VectorAssembler(inputCols=features, outputCol="features")
        scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True)
        prep = Pipeline(stages=[assembler, scaler]).fit(df_sub)
        ready = prep.transform(df_sub).cache()
        evaluator = ClusteringEvaluator(
            featuresCol="scaled_features", predictionCol="prediction",
            metricName="silhouette", distanceMeasure="squaredEuclidean",
        )
        for k in k_values:
            model = KMeans(k=k, seed=KMEANS_SEED, featuresCol="scaled_features").fit(ready)
            pred = model.transform(ready)
            pd_pred = pred.select(
                "record_key", "city", "pm1", "pm25", "um003",
                vector_to_array("scaled_features").alias("scaled"),
                "prediction",
            ).toPandas()
            sil_euc = float(silhouette_score(pd_pred["scaled"].tolist(), pd_pred["prediction"].tolist(), metric="euclidean"))
            sil_sq = float(evaluator.evaluate(pred))
            metric_rows.append({
                "scenario": scenario,
                "variant": variant,
                "k": k,
                "rows": len(pd_pred),
                "wssse": round(float(model.summary.trainingCost), 2),
                "silhouette_sq_spark": round(sil_sq, 4),
                "silhouette_euclidean": round(sil_euc, 4),
            })
            if k == 2:
                pred_k2[variant] = pd_pred
                feat_k2[variant] = pd_pred.set_index("record_key")["scaled"]
        ready.unpersist()
        df_sub.unpersist()

    ari_rows = []
    asli_idx = pred_k2["asli"].set_index("record_key")
    for variant in ["pooled", "perkota"]:
        sub_idx = pred_k2[variant].set_index("record_key")
        joined = asli_idx[["prediction"]].join(sub_idx[["prediction"]], how="inner", lsuffix="_asli", rsuffix="_baru")
        ari = float(adjusted_rand_score(joined["prediction_asli"], joined["prediction_baru"]))
        # Account for potential 0/1 label permutation when counting shifted observations
        diff_direct = int((joined["prediction_asli"] != joined["prediction_baru"]).sum())
        diff_flipped = int((joined["prediction_asli"] != (1 - joined["prediction_baru"])).sum())
        shifted = min(diff_direct, diff_flipped)
        label_flipped = diff_flipped < diff_direct

        keys = subsets[variant]
        sil_orig_on_subset = float(silhouette_score(
            feat_k2["asli"].loc[keys].tolist(),
            asli_idx.loc[keys, "prediction"].tolist(),
            metric="euclidean",
        ))
        sil_retrained = next(
            r["silhouette_euclidean"]
            for r in metric_rows
            if r["variant"] == variant and r["k"] == 2
        )
        ari_rows.append({
            "scenario": scenario,
            "variant": variant,
            "common_rows": len(joined),
            "ari_vs_asli": round(ari, 4),
            "shifted_rows": shifted,
            "label_id_flipped": label_flipped,
            "sil_asli_on_subset": round(sil_orig_on_subset, 4),
            "sil_retrained_on_subset": sil_retrained,
        })

    profile_rows = []
    dist_rows = []
    for variant, pd_pred in pred_k2.items():
        grp = pd_pred.groupby("prediction").agg(
            observations=("pm25", "count"),
            mean_pm1=("pm1", "mean"),
            mean_pm25=("pm25", "mean"),
            median_pm25=("pm25", "median"),
            mean_um003=("um003", "mean"),
        ).reset_index()
        for r in grp.to_dict("records"):
            profile_rows.append({
                "scenario": scenario,
                "variant": variant,
                "prediction": int(r["prediction"]),
                "observations": int(r["observations"]),
                "mean_pm1": round(float(r["mean_pm1"]), 2),
                "mean_pm25": round(float(r["mean_pm25"]), 2),
                "median_pm25": round(float(r["median_pm25"]), 2),
                "mean_um003": round(float(r["mean_um003"]), 2),
            })
        ct = pd.crosstab(pd_pred["city"], pd_pred["prediction"])
        for city, row in ct.iterrows():
            total_c = int(row.sum())
            for pred_id in sorted(ct.columns):
                cnt = int(row[pred_id])
                dist_rows.append({
                    "scenario": scenario,
                    "variant": variant,
                    "city": city,
                    "prediction": int(pred_id),
                    "observations": cnt,
                    "percentage": round(100.0 * cnt / total_c, 2),
                })

    return dropped_rows, metric_rows, ari_rows, profile_rows, dist_rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Outlier sensitivity analysis (original vs pooled IQR vs per-city IQR)")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--source", choices=["parquet", "mongodb"], default="parquet")
    args = parser.parse_args()

    spark = create_spark("OpenAQ-Outlier-Sensitivity", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.source == "parquet" and (PARQUET_DIR / "hourly").exists():
            base = spark.read.parquet(str(PARQUET_DIR / "hourly"))
        else:
            base = read_mongo_collection(spark, HOURLY_COLLECTION)

        data = (
            base.dropna(subset=["pm1", "pm25", "um003"])
                .filter((F.col("pm1") >= 0) & (F.col("pm25") >= 0) & (F.col("um003") >= 0))
                .withColumn("pm1_log", F.log1p("pm1"))
                .withColumn("pm25_log", F.log1p("pm25"))
                .withColumn("um003_log", F.log1p("um003"))
                .cache()
        )
        pdf = data.select("record_key", "city", "pm1", "pm25", "um003", "pm1_log", "pm25_log", "um003_log").toPandas()
        print(f"Total actual observations loaded: {len(pdf)}")

        all_dropped, all_metrics, all_ari, all_profiles, all_dist = [], [], [], [], []
        for scenario in ["A", "B"]:
            d, m, a, p, dist = run_for_scenario(data, pdf, scenario, FEATURE_SCENARIOS[scenario], [2, 3, 4, 5, 6])
            all_dropped.extend(d)
            all_metrics.extend(m)
            all_ari.extend(a)
            all_profiles.extend(p)
            all_dist.extend(dist)

        OUT_DIR.mkdir(parents=True, exist_ok=True)
        df_dropped = pd.DataFrame(all_dropped)
        df_metrics = pd.DataFrame(all_metrics)
        df_ari = pd.DataFrame(all_ari)
        df_profiles = pd.DataFrame(all_profiles)
        df_dist = pd.DataFrame(all_dist)

        df_dropped.to_csv(OUT_DIR / "outlier_dropped_summary.csv", index=False)
        df_metrics.to_csv(OUT_DIR / "outlier_metrics.csv", index=False)
        df_ari.to_csv(OUT_DIR / "outlier_ari_comparison.csv", index=False)
        df_profiles.to_csv(OUT_DIR / "outlier_cluster_profiles.csv", index=False)
        df_dist.to_csv(OUT_DIR / "outlier_city_distribution.csv", index=False)

        print("\n=== DROPPED OBSERVATIONS (IQR 1.5x) ===")
        print(df_dropped.to_string(index=False))
        print("\n=== METRICS (k=2) ===")
        print(df_metrics[df_metrics["k"] == 2].to_string(index=False))
        print("\n=== ARI & SILHOUETTE COMPARISON VS ORIGINAL (k=2) ===")
        print(df_ari.to_string(index=False))
        print("\n=== CLUSTER PROFILES (k=2) ===")
        print(df_profiles.to_string(index=False))
        print("\n=== CLUSTER DISTRIBUTION PER CITY (k=2) ===")
        print(df_dist.to_string(index=False))
        print(f"\nSaved outlier sensitivity outputs to: {OUT_DIR}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
