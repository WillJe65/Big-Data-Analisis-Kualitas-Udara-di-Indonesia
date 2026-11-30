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


def create_spark(app_name: str, master: str | None = None) -> SparkSession:
    _configure_windows_env()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    uri = MONGO_URI.rstrip("/")
    builder = (
        SparkSession.builder
        .master(master or SPARK_MASTER)
        .appName(app_name)
        .config("spark.jars.packages", MONGO_SPARK_CONNECTOR)
        .config("spark.mongodb.read.connection.uri", uri)
        .config("spark.mongodb.write.connection.uri", uri)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if os.environ.get("HADOOP_HOME"):
        builder = builder.config("spark.hadoop.hadoop.home.dir", os.environ["HADOOP_HOME"])
    return builder.getOrCreate()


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
    output_folder = str(output_folder)
    (
        df.coalesce(1).write.mode("overwrite")
        .option("header", True)
        .option("encoding", "UTF-8")
        .csv(output_folder)
    )
