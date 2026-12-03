#!/usr/bin/env python3
"""
Deterministic synthetic datasets with the same schema as the taxi data, for edge cases and skew:

    python3 data/generate_synthetic.py --rows 200000 --version synth-small
    python3 data/generate_synthetic.py --rows 3000000 --skew 0.6 --version synth-skew   # 60% of trips in zone 132
    python3 data/generate_synthetic.py --rows 2000000 --zones 500000 --version synth-bigdim  # large lookup table

Edge cases always included: NULL pickup zones and passenger counts, zero/negative fares, a pickup zone
that never matches the zone table, duplicate zone ids (duplicate join keys), groups spread across
every partition, and one row group whose rows all fail `fare_amount > 0` (an empty partition after filtering).
"""
import argparse
import os

import numpy as np
import pandas as pd

from dataset_common import write_dataset

HERE = os.path.dirname(os.path.abspath(__file__))
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR", "Unknown"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=200_000)
    ap.add_argument("--zones", type=int, default=265)
    ap.add_argument("--skew", type=float, default=0.0, help="fraction of trips assigned to one hot zone")
    ap.add_argument("--hot-zone", type=int, default=132)
    ap.add_argument("--files", type=int, default=3)
    ap.add_argument("--row-groups-per-file", type=int, default=4)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--version", default=None)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    n = args.rows
    pickup = rng.integers(1, args.zones + 1, size=n).astype("float64")
    if args.skew > 0:
        hot = rng.random(n) < args.skew
        pickup[hot] = args.hot_zone
    pickup[rng.random(n) < 0.002] = np.nan                       # NULL pickup zones
    pickup[rng.random(n) < 0.001] = args.zones + 1000            # zone id missing from lookup

    fare = rng.gamma(2.0, 9.0, size=n) * 100
    fare = np.round(fare).astype("int64")
    fare[rng.random(n) < 0.01] = 0
    fare[rng.random(n) < 0.005] *= -1
    # Make the very last row group contain only non-positive fares -> empty after WHERE fare_amount > 0
    rg_rows = int(np.ceil(np.ceil(n / args.files) / args.row_groups_per_file))
    fare[n - min(rg_rows, n // 12 or 1):] = -abs(fare[n - min(rg_rows, n // 12 or 1):])

    passengers = rng.integers(1, 6, size=n).astype("float64")
    passengers[rng.random(n) < 0.03] = np.nan

    tip = np.round(fare * rng.uniform(0, 0.3, size=n)).astype("int64")
    trips = pd.DataFrame({
        "trip_id": np.arange(1, n + 1, dtype="int64"),
        "pickup_zone_id": pd.array(pickup, dtype="Float64").astype("Int32"),
        "dropoff_zone_id": pd.array(rng.integers(1, args.zones + 1, size=n), dtype="Int32"),
        "passenger_count": pd.array(passengers, dtype="Float64").astype("Int32"),
        "trip_distance": np.round(rng.exponential(3.0, size=n), 2),
        "fare_amount_cents": pd.array(fare, dtype="Int64"),
        "tip_amount_cents": pd.array(tip, dtype="Int64"),
        "total_amount_cents": pd.array(fare + tip + 250, dtype="Int64"),
        "payment_type": pd.array(rng.integers(1, 5, size=n), dtype="Int32"),
        "pickup_hour": pd.array(rng.integers(0, 24, size=n), dtype="Int32"),
    })

    zid = np.arange(1, args.zones + 1)
    zones = pd.DataFrame({
        "zone_id": pd.array(zid, dtype="Int32"),
        "borough": pd.array([BOROUGHS[i % len(BOROUGHS)] for i in zid], dtype="string"),
        "zone": pd.array([f"Zone {i}" for i in zid], dtype="string"),
        "service_zone": pd.array(["Yellow Zone" if i % 3 else "Boro Zone" for i in zid], dtype="string"),
    })
    # duplicate join key: zone 7 appears twice (a trip in zone 7 joins to two rows, as in SQL)
    dup = zones[zones["zone_id"] == 7].copy()
    dup["zone"] = "Zone 7 (duplicate)"
    zones = pd.concat([zones, dup], ignore_index=True)

    version = args.version or f"synth-{n}-z{args.zones}-skew{args.skew}"
    out = os.path.join(HERE, "datasets", version)
    write_dataset(out, version, f"Synthetic: {n} trips, {args.zones} zones, skew={args.skew}",
                  trips, zones, args.files, args.row_groups_per_file)


if __name__ == "__main__":
    main()
