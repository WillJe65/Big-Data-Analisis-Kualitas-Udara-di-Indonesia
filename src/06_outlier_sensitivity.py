"""Outlier sensitivity analysis adapted from E:\\Tugas\\MahaData\\tubes\\_cek_outlier.py.

Compares K-Means clustering on original data, pooled IQR-cleaned data (1.5x),
and per-city IQR-cleaned data (1.5x) for Model A and Model B without altering
pipeline outputs.
"""
from __future__ import annotations

import argparse
import pandas as pd
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from sklearn.metrics import adjusted_rand_score, silhouette_score

from clustering_core import (
    build_kmeans_pipeline,
    compute_silhouettes,
    load_hourly_data,
    prepare_log_features,
)
from config import FEATURE_SCENARIOS, OUTPUT_DIR
from spark_utils import create_spark

OUT_DIR = OUTPUT_DIR / "outlier_sensitivity"


def compute_iqr_masks(pdf: pd.DataFrame, cols: list[str]) -> tuple[pd.Series, pd.Series]:
    mask_pool = pd.Series(True, index=pdf.index)
    mask_city = pd.Series(True, index=pdf.index)
    for col in cols:
        q1, q3 = pdf[col].quantile([0.25, 0.75])
        iqr = q3 - q1
        mask_pool &= (pdf[col] >= q1 - 1.5 * iqr) & (pdf[col] <= q3 + 1.5 * iqr)

        q = pdf.groupby("city")[col].quantile([0.25, 0.75]).unstack()
        city_iqr = q[0.75] - q[0.25]
        lo = q[0.25] - 1.5 * city_iqr
        hi = q[0.75] + 1.5 * city_iqr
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
    for variant, mask in (("pooled", mask_pool), ("perkota", mask_city)):
        per_city = pdf.loc[~mask, "city"].value_counts().to_dict()
        dropped_rows.append({
            "scenario": scenario,
            "variant": variant,
            "initial_rows": len(pdf),
            "dropped_total": int((~mask).sum()),
            "retained_rows": int(mask.sum()),
            "dropped_Bali": int(per_city.get("Bali", 0)),
            "dropped_Jakarta": int(per_city.get("Jakarta", 0)),
            "dropped_Medan": int(per_city.get("Medan", 0)),
        })

    metric_rows, pred_k2, feat_k2 = [], {}, {}
    for variant, keys in subsets.items():
        df_sub = data.filter(F.col("record_key").isin(keys)).cache()
        for k in k_values:
            model = build_kmeans_pipeline(features, k).fit(df_sub)
            pred = model.transform(df_sub).cache()
            sil_euc, sil_sq = compute_silhouettes(pred)
            metric_rows.append({
                "scenario": scenario,
                "variant": variant,
                "k": k,
                "rows": len(keys),
                "wssse": round(float(model.stages[-1].summary.trainingCost), 2),
                "silhouette_sq_spark": round(sil_sq, 4) if sil_sq is not None else None,
                "silhouette_euclidean": round(sil_euc, 4) if sil_euc is not None else None,
            })
            if k == 2:
                pd_pred = pred.select(
                    "record_key", "city", "pm1", "pm25", "um003",
                    vector_to_array("scaled_features").alias("scaled"),
                    "prediction",
                ).toPandas()
                pred_k2[variant] = pd_pred
                feat_k2[variant] = pd_pred.set_index("record_key")["scaled"]
            pred.unpersist()
        df_sub.unpersist()

    ari_rows = []
    asli_idx = pred_k2["asli"].set_index("record_key")
    for variant in ("pooled", "perkota"):
        sub_idx = pred_k2[variant].set_index("record_key")
        joined = asli_idx[["prediction"]].join(sub_idx[["prediction"]], how="inner", lsuffix="_asli", rsuffix="_baru")
        diff_direct = int((joined["prediction_asli"] != joined["prediction_baru"]).sum())
        diff_flipped = int((joined["prediction_asli"] != (1 - joined["prediction_baru"])).sum())
        keys = subsets[variant]
        sil_orig_on_subset = float(silhouette_score(
            feat_k2["asli"].loc[keys].tolist(),
            asli_idx.loc[keys, "prediction"].tolist(),
            metric="euclidean",
        ))
        sil_retrained = next(r["silhouette_euclidean"] for r in metric_rows if r["variant"] == variant and r["k"] == 2)
        ari_rows.append({
            "scenario": scenario,
            "variant": variant,
            "common_rows": len(joined),
            "ari_vs_asli": round(float(adjusted_rand_score(joined["prediction_asli"], joined["prediction_baru"])), 4),
            "shifted_rows": min(diff_direct, diff_flipped),
            "label_id_flipped": diff_flipped < diff_direct,
            "sil_asli_on_subset": round(sil_orig_on_subset, 4),
            "sil_retrained_on_subset": sil_retrained,
        })

    profile_rows, dist_rows = [], []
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
    parser.add_argument("--source", choices=["auto", "parquet", "csv", "mongodb"], default="auto")
    args = parser.parse_args()

    spark = create_spark("OpenAQ-Outlier-Sensitivity", master=args.master, use_mongo=(args.source == "mongodb"))
    spark.sparkContext.setLogLevel("WARN")
    try:
        base = load_hourly_data(spark, source=args.source)
        data = prepare_log_features(base).cache()
        pdf = data.select("record_key", "city", "pm1", "pm25", "um003", "pm1_log", "pm25_log", "um003_log").toPandas()
        print(f"Total actual observations loaded: {len(pdf)}")

        all_dropped, all_metrics, all_ari, all_profiles, all_dist = [], [], [], [], []
        for scenario in ("A", "B"):
            d, m, a, p, dist = run_for_scenario(data, pdf, scenario, FEATURE_SCENARIOS[scenario], [2, 3, 4, 5, 6])
            all_dropped.extend(d)
            all_metrics.extend(m)
            all_ari.extend(a)
            all_profiles.extend(p)
            all_dist.extend(dist)

        OUT_DIR.mkdir(parents=True, exist_ok=True)
        outputs = {
            "outlier_dropped_summary.csv": pd.DataFrame(all_dropped),
            "outlier_metrics.csv": pd.DataFrame(all_metrics),
            "outlier_ari_comparison.csv": pd.DataFrame(all_ari),
            "outlier_cluster_profiles.csv": pd.DataFrame(all_profiles),
            "outlier_city_distribution.csv": pd.DataFrame(all_dist),
        }
        for filename, frame in outputs.items():
            frame.to_csv(OUT_DIR / filename, index=False)

        print("\n=== DROPPED OBSERVATIONS (IQR 1.5x) ===")
        print(outputs["outlier_dropped_summary.csv"].to_string(index=False))
        print("\n=== METRICS (k=2) ===")
        df_m = outputs["outlier_metrics.csv"]
        print(df_m[df_m["k"] == 2].to_string(index=False))
        print("\n=== ARI & SILHOUETTE COMPARISON VS ORIGINAL (k=2) ===")
        print(outputs["outlier_ari_comparison.csv"].to_string(index=False))
        print(f"\nSaved outlier sensitivity outputs to: {OUT_DIR}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
