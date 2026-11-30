"""Benchmark Spark transformation with three shuffle-partition configurations.

Use the benchmark collection after optional synthetic-volume expansion. The script
keeps the Spark master fixed and varies partition counts (1, 2, 4), as permitted by
the assignment. It reports median wall time, speedup and parallel efficiency.
"""
from __future__ import annotations

import argparse
import statistics
import time
import pandas as pd
from pyspark.sql import functions as F
from config import MONGO_URI, MONGO_DATABASE, BENCHMARK_COLLECTION, RAW_COLLECTION, OUTPUT_DIR
from spark_utils import create_spark, read_mongo_collection

PARAMETERS = ["pm1", "pm25", "um003", "temperature", "relativehumidity"]


def workload(df, partitions: int):
    data = (
        df.filter(F.col("parameter").isin(PARAMETERS))
          .withColumn("value", F.col("value").cast("double"))
          .filter(F.col("value").isNotNull() & (F.col("value") >= 0))
          .withColumn("timestamp_local", F.regexp_extract(
              "datetime_from_local", r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", 1
          ))
          .repartition(partitions)
    )
    result = (
        data.groupBy("location_id", "city", "timestamp_local")
            .pivot("parameter", PARAMETERS)
            .agg(F.avg("value"))
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--collection", default=RAW_COLLECTION)
    parser.add_argument("--partitions", default="1,2,4")
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    partitions = [int(x.strip()) for x in args.partitions.split(",") if x.strip()]
    if len(set(partitions)) < 3:
        raise ValueError("Dosen meminta minimal tiga konfigurasi; isi setidaknya tiga jumlah partition.")

    spark = create_spark("OpenAQ-Parallel-Benchmark", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = (
            spark.read.format("mongodb")
            .option("database", MONGO_DATABASE)
            .option("collection", args.collection)
            .load()
        )
        synthetic_count = raw.filter(F.col("is_synthetic") == True).count()
        actual_count = raw.filter(F.col("is_synthetic") == False).count()
        print(f"Benchmark collection={args.collection}; actual={actual_count:,}; synthetic={synthetic_count:,}")

        rows = []
        for p in partitions:
            spark.conf.set("spark.sql.shuffle.partitions", str(p))
            # Warm-up reduces first-run overhead effects; not included in reported times.
            for _ in range(args.warmups):
                workload(raw, p).count()
            times = []
            row_count = None
            for rep in range(1, args.repeats + 1):
                start = time.perf_counter()
                row_count = workload(raw, p).count()
                elapsed = time.perf_counter() - start
                times.append(elapsed)
                print(f"partitions={p} repetition={rep} rows={row_count:,} time={elapsed:.4f}s")
            rows.append({
                "partitions": p,
                "master": args.master,
                "median_seconds": statistics.median(times),
                "min_seconds": min(times),
                "max_seconds": max(times),
                "output_rows": row_count,
                "source_collection": args.collection,
                "source_actual_rows": actual_count,
                "source_synthetic_rows": synthetic_count,
            })

        result = pd.DataFrame(rows).sort_values("partitions")
        baseline = float(result.iloc[0]["median_seconds"])
        baseline_p = float(result.iloc[0]["partitions"])
        result["speedup_vs_lowest_partition"] = baseline / result["median_seconds"]
        result["parallel_efficiency"] = result["speedup_vs_lowest_partition"] / (result["partitions"] / baseline_p)
        result["interpretation_note"] = (
            "Eksperimen lokal; perubahan partition bukan bukti multi-node. Waktu dapat dipengaruhi cache, I/O, dan overhead shuffle."
        )
        out = OUTPUT_DIR / "performance" / "benchmark_partitions.csv"
        out.parent.mkdir(parents=True, exist_ok=True)
        result.to_csv(out, index=False)
        print("\n=== BENCHMARK SUMMARY ===")
        print(result.to_string(index=False))
        print(f"Saved: {out}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
