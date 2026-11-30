"""Read Bronze raw documents from MongoDB, transform with Spark, write Silver.

Demonstrates:
- Spark DataFrame operations and Spark SQL;
- lazy evaluation (transformations execute only when an action is called);
- shuffle through repartition + groupBy/pivot;
- long-to-wide hourly aggregation for dashboard and ML.
"""
from __future__ import annotations

import argparse
from pathlib import Path
from pyspark.sql import functions as F
from config import (
    RAW_COLLECTION, HOURLY_COLLECTION, OUTPUT_DIR, PARQUET_DIR,
)
from spark_utils import create_spark, read_mongo_collection, write_mongo_collection, write_csv_folder

PARAMETERS = ["pm1", "pm25", "um003", "temperature", "relativehumidity"]
PM_COLUMNS = ["pm1", "pm25", "um003"]


def build_hourly(raw):
    # Keep actual source records only; synthetic expansion is reserved for benchmarks.
    actual = raw.filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False))
    selected = (
        actual.filter(F.col("parameter").isin(PARAMETERS))
        .withColumn("value", F.col("value").cast("double"))
        .filter(F.col("value").isNotNull() & (F.col("value") >= 0))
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
        .dropDuplicates(["_id"])
    )

    # The groupBy + pivot is a shuffle operation; it converts long sensor rows
    # into one row per city and local observation hour.
    hourly = (
        selected.groupBy("location_id", "city", "timezone", "timestamp_local", "local_date", "local_hour")
        .pivot("parameter", PARAMETERS)
        .agg(F.avg("value"))
        .withColumn("record_key", F.concat_ws("|", "location_id", "timestamp_local"))
    )
    return selected, hourly


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", default=None, help="Contoh: local[2] atau local[*]")
    args = parser.parse_args()

    spark = create_spark("OpenAQ-Bronze-to-Silver", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = read_mongo_collection(spark, RAW_COLLECTION)
        print("[1] Raw schema:")
        raw.printSchema()
        print(f"[2] Partisi awal RDD: {raw.rdd.getNumPartitions()}")

        # Transformations below are lazy; count() is an action that triggers the plan.
        long_df, hourly = build_hourly(raw)
        print("[3] Rencana eksekusi Spark (lihat Exchange untuk shuffle):")
        hourly.explain(mode="formatted")
        raw_count = raw.filter(F.coalesce(F.col("is_synthetic"), F.lit(False)) == F.lit(False)).count()
        long_count = long_df.count()
        hourly_count = hourly.count()
        print(f"[4] Raw actual={raw_count:,}; parameter rows={long_count:,}; hourly rows={hourly_count:,}")
        print(f"[4b] Partisi RDD hourly setelah pivot: {hourly.rdd.getNumPartitions()}")
        print("[4c] Schema hourly (Silver):")
        hourly.printSchema()
        print("[4d] Contoh hasil pivot (5 baris pertama per kota/waktu):")
        hourly.orderBy("city", "timestamp_local").show(5, truncate=False)

        # Spark SQL demonstration for aggregate reporting.
        hourly.createOrReplaceTempView("air_quality_hourly")
        summary = spark.sql("""
            SELECT city,
                   COUNT(*) AS hourly_rows,
                   ROUND(AVG(pm25), 2) AS mean_pm25,
                   ROUND(percentile_approx(pm25, 0.5), 2) AS median_pm25,
                   ROUND(100.0 * AVG(CASE WHEN pm25 > 55 THEN 1.0 ELSE 0.0 END), 2) AS pct_hourly_above_55
            FROM air_quality_hourly
            GROUP BY city
            ORDER BY city
        """)
        summary.show(truncate=False)

        # Persist the Silver hourly dataset in MongoDB and Parquet.
        write_mongo_collection(hourly, HOURLY_COLLECTION, mode="overwrite")
        parquet_path = PARQUET_DIR / "hourly"
        parquet_path.parent.mkdir(parents=True, exist_ok=True)
        hourly.write.mode("overwrite").parquet(str(parquet_path))

        dashboard_hourly = OUTPUT_DIR / "dashboard" / "hourly"
        dashboard_summary = OUTPUT_DIR / "dashboard" / "city_summary"
        write_csv_folder(hourly, dashboard_hourly)
        write_csv_folder(summary, dashboard_summary)

        # Basic data-quality audit: missing PM columns are reported, not fabricated.
        quality = hourly.groupBy("city").agg(
            F.count("*").alias("hourly_rows"),
            *[
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"missing_{c}")
                for c in PM_COLUMNS
            ],
        ).orderBy("city")
        write_csv_folder(quality, OUTPUT_DIR / "dashboard" / "data_quality")
        print("[5] Silver MongoDB, Parquet, and dashboard CSV outputs saved.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
