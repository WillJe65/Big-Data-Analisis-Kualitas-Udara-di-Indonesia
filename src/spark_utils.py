"""Spark helpers using the MongoDB Spark Connector 10.x API."""
from __future__ import annotations

import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from config import MONGO_URI, MONGO_DATABASE, MONGO_SPARK_CONNECTOR, ROOT_DIR, SPARK_MASTER


def _configure_windows_env() -> None:
    """Configure local Python executable and optional project-local Hadoop bin on Windows."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        local_hadoop = ROOT_DIR / ".hadoop"
        winutils = local_hadoop / "bin" / "winutils.exe"
        if winutils.exists():
            os.environ["HADOOP_HOME"] = str(local_hadoop)
            bin_dir = str(local_hadoop / "bin")
            if bin_dir not in os.environ.get("PATH", ""):
                os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def create_spark(app_name: str, master: str | None = None, use_mongo: bool = True) -> SparkSession:
    _configure_windows_env()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder
        .master(master or SPARK_MASTER)
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if use_mongo:
        uri = MONGO_URI.rstrip("/")
        builder = (
            builder
            .config("spark.jars.packages", MONGO_SPARK_CONNECTOR)
            .config("spark.mongodb.read.connection.uri", uri)
            .config("spark.mongodb.write.connection.uri", uri)
        )
    if os.environ.get("HADOOP_HOME"):
        builder = builder.config("spark.hadoop.hadoop.home.dir", os.environ["HADOOP_HOME"])
    return builder.getOrCreate()


def _can_use_hadoop_write() -> bool:
    """Return True when Spark native Hadoop writes are supported."""
    return os.name != "nt" or bool(os.environ.get("HADOOP_HOME"))


def read_mongo_collection(spark: SparkSession, collection: str):
    return (
        spark.read.format("mongodb")
        .option("database", MONGO_DATABASE)
        .option("collection", collection)
        .load()
    )


def write_mongo_collection(df, collection: str, mode: str = "overwrite") -> None:
    (
        df.write.format("mongodb")
        .mode(mode)
        .option("database", MONGO_DATABASE)
        .option("collection", collection)
        .save()
    )


def write_csv_folder(df, output_folder) -> None:
    """Write a single-part CSV folder for the lightweight Streamlit dashboard."""
    folder = Path(output_folder)
    if _can_use_hadoop_write():
        (
            df.coalesce(1).write.mode("overwrite")
            .option("header", True)
            .option("encoding", "UTF-8")
            .csv(str(folder))
        )
        return

    folder.mkdir(parents=True, exist_ok=True)
    for existing in folder.glob("part-*.csv"):
        existing.unlink()
    df.toPandas().to_csv(folder / "part-00000.csv", index=False, encoding="utf-8")


def write_parquet_safe(df, output_folder) -> None:
    """Write a Parquet folder using Spark or a pandas fallback on Windows without winutils."""
    folder = Path(output_folder)
    if _can_use_hadoop_write():
        folder.parent.mkdir(parents=True, exist_ok=True)
        df.write.mode("overwrite").parquet(str(folder))
        return

    folder.mkdir(parents=True, exist_ok=True)
    for existing in folder.glob("*.parquet"):
        existing.unlink()
    df.toPandas().to_parquet(folder / "part-00000.parquet", index=False)
