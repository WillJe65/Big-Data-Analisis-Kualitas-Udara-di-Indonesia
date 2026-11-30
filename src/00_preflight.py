"""Validate the three raw CSVs before starting MongoDB/Spark."""
from __future__ import annotations
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path
from config import RAW_DATA_DIR, RAW_FILENAMES, LOCATION_MAP, OUTPUT_DIR

REQUIRED = {"location_id", "sensor_id", "parameter", "units", "value", "datetime_from_utc", "datetime_from_local"}


def main():
    report = {"files": [], "total_records": 0, "unique_city_hours": 0, "warnings": []}
    all_city_hours = set()
    for loc_id, filename in RAW_FILENAMES.items():
        path = RAW_DATA_DIR / filename
        if not path.exists():
            raise FileNotFoundError(f"File belum ditemukan: {path}")
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            cols = set(reader.fieldnames or [])
            missing = REQUIRED - cols
            if missing:
                raise ValueError(f"Kolom wajib hilang pada {filename}: {sorted(missing)}")
            count = 0
            parameters = Counter()
            city_hours = set()
            keys = set()
            for row in reader:
                count += 1
                if row["location_id"] != loc_id:
                    raise ValueError(f"Location ID tidak cocok pada {filename}")
                parameters[row["parameter"]] += 1
                # Preserve the city-local wall-clock time for hourly grouping.
                city_hours.add(row["datetime_from_local"][:19])
                keys.add((row["sensor_id"], row["parameter"], row["datetime_from_utc"]))
            if len(keys) != count:
                report["warnings"].append(f"Duplikasi natural key ditemukan pada {filename}")
            city = LOCATION_MAP[loc_id]["city"]
            all_city_hours.update((city, h) for h in city_hours)
            report["files"].append({
                "file": filename, "city": city, "location_id": loc_id,
                "records": count, "distinct_city_hours": len(city_hours),
                "parameters": dict(parameters), "duplicate_natural_keys": count - len(keys),
            })
            report["total_records"] += count
    report["unique_city_hours"] = len(all_city_hours)
    out = OUTPUT_DIR / "preflight_summary.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"\nPreflight report: {out}")

if __name__ == "__main__":
    main()
