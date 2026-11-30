"""Batch-ingest the three OpenAQ CSV files into MongoDB (Bronze/raw layer).

Run from project root:
    python src/01_ingest_mongodb.py

The natural key makes repeated runs idempotent (the same source row is updated,
not duplicated). Original sensor fields are kept; values are converted to numeric.
"""
from __future__ import annotations

import argparse
import csv
from collections import Counter
from pathlib import Path
from pymongo import MongoClient, ReplaceOne
from pymongo.errors import BulkWriteError

from config import (
    LOCATION_MAP, MONGO_URI, MONGO_DATABASE, RAW_COLLECTION,
    RAW_DATA_DIR, RAW_FILENAMES,
)

REQUIRED_COLUMNS = {
    "location_id", "sensor_id", "parameter", "units", "value",
    "datetime_from_utc", "datetime_from_local", "datetime_to_utc",
    "datetime_to_local", "coverage_percent",
}
BATCH_SIZE = 1000


def maybe_float(value: str | None):
    if value is None or value.strip() == "":
        return None
    return float(value)


def parse_row(row: dict, source_file: str) -> dict:
    location_id = str(row["location_id"])
    if location_id not in LOCATION_MAP:
        raise ValueError(f"Location ID tidak terdaftar: {location_id}")

    sensor_id = str(row["sensor_id"])
    parameter = str(row["parameter"]).lower()
    utc_from = str(row["datetime_from_utc"])
    # A stable natural key provides idempotent batch ingestion.
    record_id = "|".join([location_id, sensor_id, parameter, utc_from])

    doc = {
        "_id": record_id,
        "location_id": location_id,
        "city": LOCATION_MAP[location_id]["city"],
        "timezone": LOCATION_MAP[location_id]["timezone"],
        "sensor_id": sensor_id,
        "parameter": parameter,
        "units": row.get("units"),
        "value": maybe_float(row.get("value")),
        "datetime_from_utc": utc_from,
        "datetime_from_local": row.get("datetime_from_local"),
        "datetime_to_utc": row.get("datetime_to_utc"),
        "datetime_to_local": row.get("datetime_to_local"),
        "min": maybe_float(row.get("min")),
        "max": maybe_float(row.get("max")),
        "avg": maybe_float(row.get("avg")),
        "coverage_percent": maybe_float(row.get("coverage_percent")),
        "source_file": source_file,
        "is_synthetic": False,
    }
    return doc


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch ingestion OpenAQ CSV -> MongoDB")
    parser.add_argument("--data-dir", type=Path, default=RAW_DATA_DIR)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    args = parser.parse_args()

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    collection = client[MONGO_DATABASE][RAW_COLLECTION]
    collection.create_index([("city", 1), ("datetime_from_local", 1)])
    collection.create_index([("location_id", 1), ("parameter", 1)])

    total = 0
    per_city = Counter()
    missing_files = []

    for location_id, filename in RAW_FILENAMES.items():
        path = args.data_dir / filename
        if not path.exists():
            missing_files.append(str(path))
            continue

        operations = []
        file_count = 0
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            columns = set(reader.fieldnames or [])
            missing_columns = REQUIRED_COLUMNS - columns
            if missing_columns:
                raise ValueError(f"Kolom wajib hilang pada {filename}: {sorted(missing_columns)}")

            for row in reader:
                if str(row["location_id"]) != location_id:
                    raise ValueError(
                        f"Location ID di dalam {filename} tidak sesuai dengan ID pada nama file."
                    )
                doc = parse_row(row, filename)
                operations.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
                file_count += 1
                if len(operations) >= args.batch_size:
                    collection.bulk_write(operations, ordered=False)
                    operations.clear()
            if operations:
                collection.bulk_write(operations, ordered=False)

        city = LOCATION_MAP[location_id]["city"]
        total += file_count
        per_city[city] += file_count
        print(f"{city:8s} | {file_count:5d} record | {filename}")

    if missing_files:
        raise FileNotFoundError("CSV belum ditemukan:\n- " + "\n- ".join(missing_files))

    actual = collection.count_documents({"is_synthetic": False})
    print("-" * 55)
    print(f"Total record dibaca dari CSV : {total}")
    print(f"Total dokumen raw di MongoDB : {actual}")
    print(f"Database.collection          : {MONGO_DATABASE}.{RAW_COLLECTION}")
    if actual < total:
        print("PERHATIAN: jumlah dokumen raw lebih kecil dari jumlah baris CSV; periksa key unik.")

    client.close()


if __name__ == "__main__":
    main()
