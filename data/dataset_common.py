"""Shared helpers: write partitioned Parquet + manifest + PostgreSQL reference CSVs."""
import hashlib
import json
import math
import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

TRIPS_COLUMNS = [
    # logical name, logical type, physical parquet column
    ("trip_id", "BIGINT", "trip_id"),
    ("pickup_zone_id", "INTEGER", "pickup_zone_id"),
    ("dropoff_zone_id", "INTEGER", "dropoff_zone_id"),
    ("passenger_count", "INTEGER", "passenger_count"),
    ("trip_distance", "DOUBLE", "trip_distance"),
    ("fare_amount", "DECIMAL(12,2)", "fare_amount_cents"),
    ("tip_amount", "DECIMAL(12,2)", "tip_amount_cents"),
    ("total_amount", "DECIMAL(12,2)", "total_amount_cents"),
    ("payment_type", "INTEGER", "payment_type"),
    ("pickup_hour", "INTEGER", "pickup_hour"),
]
ZONES_COLUMNS = [
    ("zone_id", "INTEGER", "zone_id"),
    ("borough", "VARCHAR", "borough"),
    ("zone", "VARCHAR", "zone"),
    ("service_zone", "VARCHAR", "service_zone"),
]

TRIPS_SCHEMA = pa.schema([
    ("trip_id", pa.int64()),
    ("pickup_zone_id", pa.int32()),
    ("dropoff_zone_id", pa.int32()),
    ("passenger_count", pa.int32()),
    ("trip_distance", pa.float64()),
    ("fare_amount_cents", pa.int64()),
    ("tip_amount_cents", pa.int64()),
    ("total_amount_cents", pa.int64()),
    ("payment_type", pa.int32()),
    ("pickup_hour", pa.int32()),
])
ZONES_SCHEMA = pa.schema([
    ("zone_id", pa.int32()),
    ("borough", pa.string()),
    ("zone", pa.string()),
    ("service_zone", pa.string()),
])

PG_DDL = """
DROP TABLE IF EXISTS trips;
DROP TABLE IF EXISTS zones;
CREATE TABLE trips (
  trip_id BIGINT, pickup_zone_id INTEGER, dropoff_zone_id INTEGER, passenger_count INTEGER,
  trip_distance DOUBLE PRECISION, fare_amount NUMERIC(12,2), tip_amount NUMERIC(12,2),
  total_amount NUMERIC(12,2), payment_type INTEGER, pickup_hour INTEGER);
CREATE TABLE zones (zone_id INTEGER, borough VARCHAR, zone VARCHAR, service_zone VARCHAR);
"""


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cents_to_str(series):
    """Exact decimal text for integer cents, NULL-preserving (PostgreSQL CSV empty = NULL)."""
    c = series.astype("Int64")
    a = c.abs()
    s = np.where(c < 0, "-", "") + (a // 100).astype(str) + "." + (a % 100).astype(str).str.zfill(2)
    return pd.Series(s, index=series.index).where(c.notna(), "")


def write_table(df, schema, out_dir, table, files, row_groups_per_file):
    """Splits df into `files` Parquet files with `row_groups_per_file` row groups each."""
    os.makedirs(os.path.join(out_dir, table), exist_ok=True)
    n = len(df)
    file_defs = []
    per_file = math.ceil(n / files) if n else 0
    for i in range(files):
        part = df.iloc[i * per_file:(i + 1) * per_file]
        rel = f"{table}/part-{i:02d}.parquet"
        path = os.path.join(out_dir, rel)
        rg_size = max(1, math.ceil(len(part) / row_groups_per_file))
        tbl = pa.Table.from_pandas(part, schema=schema, preserve_index=False)
        pq.write_table(tbl, path, row_group_size=rg_size, compression="snappy")
        md = pq.ParquetFile(path).metadata
        file_defs.append({
            "path": rel,
            "sizeBytes": os.path.getsize(path),
            "sha256": sha256(path),
            "rowGroups": [{"index": r, "rows": md.row_group(r).num_rows,
                           "bytes": md.row_group(r).total_byte_size} for r in range(md.num_row_groups)],
        })
    return file_defs


def columns_json(cols):
    return [{"name": n, "type": t, "parquetColumn": p} for n, t, p in cols]


def write_dataset(out_dir, version, description, trips, zones, trip_files=3, row_groups_per_file=4,
                  extra_tables=None):
    os.makedirs(out_dir, exist_ok=True)
    tables = [
        {"name": "trips", "columns": columns_json(TRIPS_COLUMNS),
         "files": write_table(trips, TRIPS_SCHEMA, out_dir, "trips", trip_files, row_groups_per_file)},
        {"name": "zones", "columns": columns_json(ZONES_COLUMNS),
         "files": write_table(zones, ZONES_SCHEMA, out_dir, "zones", 1, 1)},
    ]
    for t in extra_tables or []:
        tables.append(t)
    manifest = {"datasetVersion": version, "description": description, "tables": tables}
    with open(os.path.join(out_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)

    ref = os.path.join(out_dir, "reference")
    os.makedirs(ref, exist_ok=True)
    t = trips.copy()
    for c in ["fare_amount", "tip_amount", "total_amount"]:
        t[c] = cents_to_str(t[c + "_cents"])
    t = t[[c[0] for c in TRIPS_COLUMNS]]
    for c in ["pickup_zone_id", "dropoff_zone_id", "passenger_count", "payment_type", "pickup_hour"]:
        t[c] = t[c].astype("Int64")
    t["trip_distance"] = t["trip_distance"].map(lambda v: "" if pd.isna(v) else repr(float(v)))
    t.to_csv(os.path.join(ref, "trips.csv"), index=False, header=False, na_rep="")
    zones[[c[0] for c in ZONES_COLUMNS]].to_csv(os.path.join(ref, "zones.csv"), index=False, header=False, na_rep="")
    with open(os.path.join(ref, "schema.sql"), "w") as f:
        f.write(PG_DDL)
    total = sum(rg["rows"] for fd in tables[0]["files"] for rg in fd["rowGroups"])
    nrg = sum(len(fd["rowGroups"]) for fd in tables[0]["files"])
    print(f"Wrote dataset {version}: trips={total:,} rows in {nrg} row groups, zones={len(zones)} rows -> {out_dir}")
