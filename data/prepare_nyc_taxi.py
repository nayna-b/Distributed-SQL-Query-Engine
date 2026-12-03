#!/usr/bin/env python3
"""
Downloads NYC TLC Yellow Taxi trip records + the taxi-zone lookup, normalizes them into the engine's
schema, and registers an immutable dataset version (Parquet partitions + manifest + reference CSVs).

    python3 data/prepare_nyc_taxi.py --months 2024-01            # ~2.9M trips
    python3 data/prepare_nyc_taxi.py --months 2024-01 2024-02    # ~5.9M trips
"""
import argparse
import os
import urllib.request

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from dataset_common import write_dataset

TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
HERE = os.path.dirname(os.path.abspath(__file__))


def download(url, dest):
    if os.path.exists(dest):
        return dest
    print(f"Downloading {url}")
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".part"
    urllib.request.urlretrieve(url, tmp)
    os.rename(tmp, dest)
    return dest


def to_cents(s):
    # Source amounts are doubles with 2 decimals; round once here, then everything downstream is exact.
    return np.round(s.astype("float64") * 100).astype("Int64")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="+", default=["2024-01"])
    ap.add_argument("--files", type=int, default=3)
    ap.add_argument("--row-groups-per-file", type=int, default=4)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    raw = os.path.join(HERE, "raw")
    frames = []
    for m in args.months:
        path = download(TRIP_URL.format(month=m), os.path.join(raw, f"yellow_tripdata_{m}.parquet"))
        df = pq.read_table(path, columns=[
            "tpep_pickup_datetime", "PULocationID", "DOLocationID", "passenger_count", "trip_distance",
            "fare_amount", "tip_amount", "total_amount", "payment_type"]).to_pandas()
        frames.append(df)
    src = pd.concat(frames, ignore_index=True)

    trips = pd.DataFrame({
        "trip_id": np.arange(1, len(src) + 1, dtype="int64"),
        "pickup_zone_id": src["PULocationID"].astype("Int32"),
        "dropoff_zone_id": src["DOLocationID"].astype("Int32"),
        "passenger_count": src["passenger_count"].round().astype("Int32"),   # has real NULLs
        "trip_distance": src["trip_distance"].astype("float64"),
        "fare_amount_cents": to_cents(src["fare_amount"]),                    # includes negatives/zeros
        "tip_amount_cents": to_cents(src["tip_amount"]),
        "total_amount_cents": to_cents(src["total_amount"]),
        "payment_type": src["payment_type"].astype("Int32"),
        "pickup_hour": pd.to_datetime(src["tpep_pickup_datetime"]).dt.hour.astype("Int32"),
    })

    zpath = download(ZONE_URL, os.path.join(raw, "taxi_zone_lookup.csv"))
    z = pd.read_csv(zpath)
    zones = pd.DataFrame({
        "zone_id": z["LocationID"].astype("Int32"),
        "borough": z["Borough"].astype("string"),
        "zone": z["Zone"].astype("string"),
        "service_zone": z["service_zone"].astype("string"),
    })

    version = "nyc-yellow-" + "_".join(args.months)
    out = args.out or os.path.join(HERE, "datasets", version)
    write_dataset(out, version, f"NYC TLC yellow taxi trips {', '.join(args.months)} + taxi zone lookup",
                  trips, zones, args.files, args.row_groups_per_file)


if __name__ == "__main__":
    main()
