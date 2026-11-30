"""Complementary Spark local-thread benchmark: local[1] vs local[2] vs local[4].

Keeps the workload, source collection (actual measurements_raw), and shuffle
partitions constant while varying the number of local Spark worker threads.
This is distinct from 04_benchmark_partitions.py (which fixes local[4] and
varies partition counts 1, 2, 4) and saves to a separate CSV file.
"""
from __future__ import annotations

import argparse
import statistics
import time
import pandas as pd
from pyspark.sql import functions as F

from config import MONGO_DATABASE, OUTPUT_DIR, RAW_COLLECTION
from spark_utils import create_spark

PARAMETERS = ["pm1", "pm25", "um003", "temperature", "relativehumidity"]


def workload(df, partitions: int):
    data = (
        df.filter(F.col("parameter").isin(PARAMETERS))
          .withColumn("value", F.col("value").cast("double"))
          .filter(F.col("value").isNotNull() & (F.col("value") >= 0))
          .withColumn(
              "timestamp_local",
              F.regexp_extract("datetime_from_local", r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", 1),
          )
          .repartition(partitions)
    )
    return (
        data.groupBy("location_id", "city", "timestamp_local")
            .pivot("parameter", PARAMETERS)
            .agg(F.avg("value"))
    )


def run_single_master(master: str, threads: int, collection: str, partitions: int, warmups: int, repeats: int) -> dict:
    spark = create_spark(f"OpenAQ-Thread-Benchmark-{threads}", master=master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
        raw = (
            spark.read.format("mongodb")
            .option("database", MONGO_DATABASE)
            .option("collection", collection)
            .load()
        )
        actual_count = raw.filter(F.col("is_synthetic") == False).count()
        synthetic_count = raw.filter(F.col("is_synthetic") == True).count()

        for _ in range(warmups):
            workload(raw, partitions).count()

        times = []
        row_count = None
        for rep in range(1, repeats + 1):
            start = time.perf_counter()
            row_count = workload(raw, partitions).count()
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            print(f"master={master} partitions={partitions} repetition={rep} rows={row_count:,} time={elapsed:.4f}s")

        return {
            "master": master,
            "threads": threads,
            "partitions": partitions,
            "median_seconds": statistics.median(times),
            "min_seconds": min(times),
            "max_seconds": max(times),
            "output_rows": row_count,
            "source_collection": collection,
            "source_actual_rows": actual_count,
            "source_synthetic_rows": synthetic_count,
        }
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Spark local[1], local[2], local[4] with fixed partitions")
    parser.add_argument("--threads", default="1,2,4")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--collection", default=RAW_COLLECTION)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()

    thread_counts = [int(x.strip()) for x in args.threads.split(",") if x.strip()]
    if len(set(thread_counts)) < 3:
        raise ValueError("Minimal tiga konfigurasi thread diperlukan (mis. 1,2,4).")

    rows = []
    for t in thread_counts:
        master = f"local[{t}]"
        rows.append(run_single_master(master, t, args.collection, args.partitions, args.warmups, args.repeats))

    result = pd.DataFrame(rows).sort_values("threads")
    baseline = float(result.iloc[0]["median_seconds"])
    base_t = float(result.iloc[0]["threads"])
    result["speedup_vs_local1"] = baseline / result["median_seconds"]
    result["parallel_efficiency"] = result["speedup_vs_local1"] / (result["threads"] / base_t)
    result["interpretation_note"] = (
        "Eksperimen variasi thread lokal (local[1], local[2], local[4]) dengan partition tetap; bukan cluster multi-node."
    )

    out = OUTPUT_DIR / "performance" / "benchmark_threads.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(out, index=False)
    print("\n=== THREAD BENCHMARK SUMMARY ===")
    print(result.to_string(index=False))
    print(f"Saved: {out}")


if __name__ == "__main__":
    main()
