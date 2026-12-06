"""Generate a small synthetic sample in the NYC TLC yellow-taxi format, for local runs and demos.

The sample has the same columns and types as the official monthly Parquet files and a
subset of the real zone lookup. A few percent of the trips are deliberately broken or
duplicated so the data-quality rules have something to catch.

Usage:
    python scripts/generate_sample_data.py --output data/sample --trips 5000
"""

import argparse
import csv
import os
import random
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

TLC_TRIP_SCHEMA = (
    "VendorID INT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, "
    "passenger_count DOUBLE, trip_distance DOUBLE, RatecodeID DOUBLE, store_and_fwd_flag STRING, "
    "PULocationID INT, DOLocationID INT, payment_type BIGINT, fare_amount DOUBLE, extra DOUBLE, "
    "mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE, improvement_surcharge DOUBLE, "
    "total_amount DOUBLE, congestion_surcharge DOUBLE, Airport_fee DOUBLE"
)

# A subset of the official TLC zone lookup: (LocationID, Borough, Zone, service_zone).
SAMPLE_ZONES: tuple[tuple[int, str, str, str], ...] = (
    (1, "EWR", "Newark Airport", "EWR"),
    (4, "Manhattan", "Alphabet City", "Yellow Zone"),
    (13, "Manhattan", "Battery Park City", "Yellow Zone"),
    (43, "Manhattan", "Central Park", "Yellow Zone"),
    (48, "Manhattan", "Clinton East", "Yellow Zone"),
    (61, "Brooklyn", "Crown Heights North", "Boro Zone"),
    (79, "Manhattan", "East Village", "Yellow Zone"),
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (162, "Manhattan", "Midtown East", "Yellow Zone"),
    (186, "Manhattan", "Penn Station/Madison Sq West", "Yellow Zone"),
    (230, "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
)

# Busy zones are picked more often, like in the real data.
ZONE_WEIGHTS: dict[int, int] = {161: 10, 237: 9, 236: 8, 162: 8, 132: 7, 230: 7, 186: 6, 48: 5}

MONTH_START = datetime(2024, 1, 1)
DAYS_IN_MONTH = 31
CARD, CASH = 1, 2
DEFECT_SHARE = 0.03
DUPLICATE_SHARE = 0.01

Trip = dict[str, object]


def generate_trip(rng: random.Random) -> Trip:
    """Create one plausible trip with fares built the way the TLC meter adds them up."""
    pickup_at = MONTH_START + timedelta(
        days=rng.randrange(DAYS_IN_MONTH), seconds=_pickup_second_of_day(rng)
    )
    distance = round(min(rng.lognormvariate(0.6, 0.8), 40.0), 2)
    duration_minutes = max(2.0, distance * rng.uniform(2.5, 5.0) + rng.uniform(1, 6))
    fare = round(3.0 + 2.5 * distance + 0.7 * duration_minutes, 2)
    payment_type = CARD if rng.random() < 0.8 else CASH
    tip = round(fare * rng.uniform(0.1, 0.25), 2) if payment_type == CARD else 0.0
    tolls = 6.94 if distance > 12 and rng.random() < 0.4 else 0.0
    surcharges = {"extra": 1.0, "mta_tax": 0.5, "improvement_surcharge": 1.0}
    return {
        "VendorID": rng.choice([1, 2]),
        "tpep_pickup_datetime": pickup_at,
        "tpep_dropoff_datetime": pickup_at + timedelta(minutes=duration_minutes),
        "passenger_count": float(rng.choices([1, 2, 3, 4], weights=[70, 18, 7, 5])[0]),
        "trip_distance": distance,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": _pick_zone(rng),
        "DOLocationID": _pick_zone(rng),
        "payment_type": payment_type,
        "fare_amount": fare,
        **surcharges,
        "tip_amount": tip,
        "tolls_amount": tolls,
        "total_amount": round(fare + sum(surcharges.values()) + tip + tolls + 2.5, 2),
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }


# Each defect breaks one quality rule, the way real TLC data sometimes does.
DEFECTS: dict[str, Callable[[Trip], Trip]] = {
    "dropoff_before_pickup": lambda trip: {
        **trip,
        "tpep_dropoff_datetime": trip["tpep_pickup_datetime"] - timedelta(minutes=7),
    },
    "zero_distance": lambda trip: {**trip, "trip_distance": 0.0},
    "negative_fare": lambda trip: {
        **trip,
        "fare_amount": -trip["fare_amount"],
        "total_amount": -trip["total_amount"],
    },
    "zero_passengers": lambda trip: {**trip, "passenger_count": 0.0},
    "missing_zone": lambda trip: {**trip, "PULocationID": None},
}


def generate_trips(count: int, seed: int) -> list[Trip]:
    """Create `count` trips, then break a few and duplicate a few."""
    rng = random.Random(seed)
    trips = [generate_trip(rng) for _ in range(count)]
    broken = [_break_trip(trip, rng) if rng.random() < DEFECT_SHARE else trip for trip in trips]
    duplicates = rng.sample(broken, k=int(count * DUPLICATE_SHARE))
    return broken + duplicates


def write_zone_lookup(path: Path) -> None:
    """Write the sample zone lookup CSV with the official column names."""
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        writer.writerows(SAMPLE_ZONES)


def parse_arguments() -> argparse.Namespace:
    """Read the output folder, trip count and random seed from the command line."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output", default="data/sample")
    parser.add_argument("--trips", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


def main() -> None:
    """Write `yellow_tripdata_2024-01.parquet` and `taxi_zone_lookup.csv` to the output folder."""
    arguments = parse_arguments()
    output = Path(arguments.output)
    output.mkdir(parents=True, exist_ok=True)
    # Read naive datetimes as UTC, like the Spark session, so pick-up hours are not shifted.
    os.environ["TZ"] = "UTC"
    time.tzset()
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    trips = spark.createDataFrame(generate_trips(arguments.trips, arguments.seed), TLC_TRIP_SCHEMA)
    trips_folder = output / "yellow_tripdata"
    trips.coalesce(1).write.mode("overwrite").parquet(str(trips_folder))
    write_zone_lookup(output / "taxi_zone_lookup.csv")
    print(f"Wrote {trips.count()} trips to {trips_folder} and the zone lookup to {output}")
    spark.stop()


def _pickup_second_of_day(rng: random.Random) -> int:
    hour = rng.choices(
        range(24), weights=[2, 1, 1, 1, 1, 2, 4, 6, 7, 6, 6, 6, 6, 6, 7, 7, 8, 9, 9, 8, 7, 6, 5, 3]
    )[0]
    return hour * 3600 + rng.randrange(3600)


def _pick_zone(rng: random.Random) -> int:
    zone_ids = [zone[0] for zone in SAMPLE_ZONES]
    return rng.choices(zone_ids, weights=[ZONE_WEIGHTS.get(zone_id, 2) for zone_id in zone_ids])[0]


def _break_trip(trip: Trip, rng: random.Random) -> Trip:
    return rng.choice(list(DEFECTS.values()))(trip)


if __name__ == "__main__":
    main()
