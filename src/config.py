"""Shared configuration for the Air Quality Big Data project."""
from __future__ import annotations

import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
try:
    from dotenv import load_dotenv
    load_dotenv(ROOT_DIR / ".env")
except ImportError:
    pass
RAW_DATA_DIR = ROOT_DIR / "data" / "raw"
OUTPUT_DIR = ROOT_DIR / "outputs"
DASHBOARD_DIR = OUTPUT_DIR / "dashboard"
PARQUET_DIR = OUTPUT_DIR / "parquet"
MODEL_DIR = OUTPUT_DIR / "models" / "kmeans_model_b"

MONGO_URI = os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "air_quality")
RAW_COLLECTION = os.getenv("MONGO_RAW_COLLECTION", "measurements_raw")
HOURLY_COLLECTION = os.getenv("MONGO_HOURLY_COLLECTION", "measurements_hourly")
CLUSTERED_COLLECTION = os.getenv("MONGO_CLUSTERED_COLLECTION", "measurements_clustered")
BENCHMARK_COLLECTION = os.getenv("MONGO_BENCHMARK_COLLECTION", "measurements_benchmark")
MONGO_SPARK_CONNECTOR = os.getenv(
    "SPARK_MONGO_CONNECTOR",
    "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
)
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[2]")

# Location IDs are taken from the uploaded OpenAQ CSV filenames and records.
LOCATION_MAP = {
    "6551345": {"city": "Jakarta", "timezone": "Asia/Jakarta"},
    "5586536": {"city": "Medan", "timezone": "Asia/Jakarta"},
    "6494341": {"city": "Bali", "timezone": "Asia/Makassar"},
}

# Six scenarios preserve the group's previous experiment design.
FEATURE_SCENARIOS = {
    "A": ["pm1_log", "pm25_log", "um003_log"],
    "B": ["pm1_log", "um003_log"],
    "C": ["pm25_log", "um003_log"],
    "D": ["pm1_log"],
    "E": ["pm25_log"],
    "F": ["um003_log"],
}
KMEANS_K = 2
KMEANS_SEED = 42
TRAIN_FRACTION = 0.80
PM25_REFERENCE_UG_M3 = 55.0  # 24-hour reference; hourly comparison is indicative only.

RAW_FILENAMES = {
    "6551345": "openaq_location_6551345_2026.csv",
    "5586536": "openaq_location_5586536_2026.csv",
    "6494341": "openaq_location_6494341_2026.csv",
}
