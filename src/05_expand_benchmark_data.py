"""Create a separate, explicitly synthetic MongoDB collection for scale testing.

Do NOT use this collection for EDA, model results, or dashboard decisions. The
script replicates measured source rows, assigns is_synthetic=True, and shifts the
timestamps so that benchmark rows have unique keys/time periods. Pass the volume
threshold assigned by the lecturer; this script does not invent that threshold.

Example only (replace 100000 with the lecturer's required row count):
    python src/05_expand_benchmark_data.py --target-rows 100000
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timedelta
from math import ceil
from pymongo import MongoClient, ReplaceOne
from config import MONGO_URI, MONGO_DATABASE, RAW_COLLECTION, BENCHMARK_COLLECTION

BATCH_SIZE = 1000


def shift_iso(value: str | None, days: int) -> str | None:
    if not value:
        return value
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    shifted = (dt + timedelta(days=days)).isoformat()
    return shifted.replace("+00:00", "Z") if shifted.endswith("+00:00") else shifted


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-rows", type=int, required=True,
                        help="Ambang jumlah record dari dosen; wajib diisi eksplisit.")
    parser.add_argument("--shift-days", type=int, default=21)
    args = parser.parse_args()
    if args.target_rows <= 0:
        raise ValueError("--target-rows harus positif.")

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    db = client[MONGO_DATABASE]
    source = db[RAW_COLLECTION]
    target = db[BENCHMARK_COLLECTION]

    source_count = source.count_documents({"is_synthetic": False})
    if source_count == 0:
        raise RuntimeError("Collection raw kosong. Jalankan 01_ingest_mongodb.py terlebih dahulu.")
    if args.target_rows < source_count:
        raise ValueError(f"Target {args.target_rows:,} lebih kecil dari data asli {source_count:,}.")

    # The target collection is a dedicated benchmark copy; source collection is untouched.
    target.drop()
    cursor = source.find({"is_synthetic": False})
    originals = list(cursor)
    target.insert_many(originals, ordered=False)

    multiplier = ceil(args.target_rows / source_count)
    synthetic_replicas = multiplier - 1
    operations = []
    inserted_synthetic = 0
    for replica in range(1, synthetic_replicas + 1):
        offset_days = replica * args.shift_days
        for original in originals:
            doc = deepcopy(original)
            old_id = str(doc["_id"])
            doc["_id"] = f"{old_id}|synthetic:{replica}"
            doc["datetime_from_utc"] = shift_iso(doc.get("datetime_from_utc"), offset_days)
            doc["datetime_to_utc"] = shift_iso(doc.get("datetime_to_utc"), offset_days)
            doc["datetime_from_local"] = shift_iso(doc.get("datetime_from_local"), offset_days)
            doc["datetime_to_local"] = shift_iso(doc.get("datetime_to_local"), offset_days)
            doc["is_synthetic"] = True
            doc["replica_id"] = replica
            doc["synthetic_reason"] = "controlled_replication_for_performance_benchmark_only"
            operations.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
            if len(operations) >= BATCH_SIZE:
                target.bulk_write(operations, ordered=False)
                inserted_synthetic += len(operations)
                operations.clear()
    if operations:
        target.bulk_write(operations, ordered=False)
        inserted_synthetic += len(operations)

    total = target.count_documents({})
    synthetic = target.count_documents({"is_synthetic": True})
    target.create_index([("city", 1), ("datetime_from_local", 1)])
    print(f"Source actual records       : {source_count:,}")
    print(f"Synthetic records generated : {synthetic:,}")
    print(f"Benchmark collection total  : {total:,}")
    print(f"Requested target            : {args.target_rows:,}")
    print(f"Mongo collection            : {MONGO_DATABASE}.{BENCHMARK_COLLECTION}")
    print("CATATAN: seluruh dokumen sintetis hanya untuk uji volume/kinerja, bukan analisis polusi.")
    client.close()


if __name__ == "__main__":
    main()
