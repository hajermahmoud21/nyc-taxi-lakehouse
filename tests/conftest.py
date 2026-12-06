"""Shared test fixtures: a local Spark session and a builder for raw trips."""

import os
import time
from collections.abc import Callable, Iterator
from datetime import datetime

import pytest
from pyspark.sql import DataFrame, SparkSession

from taxi_pipeline.silver import standardise_trips

RAW_TRIP_SCHEMA = (
    "VendorID INT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, "
    "passenger_count DOUBLE, trip_distance DOUBLE, RatecodeID DOUBLE, PULocationID INT, "
    "DOLocationID INT, payment_type BIGINT, fare_amount DOUBLE, tip_amount DOUBLE, "
    "tolls_amount DOUBLE, total_amount DOUBLE, _source_file STRING, _run_id STRING, "
    "_ingested_at TIMESTAMP"
)

PICKUP_AT = datetime(2024, 1, 15, 8, 0, 0)

VALID_RAW_TRIP: dict[str, object] = {
    "VendorID": 2,
    "tpep_pickup_datetime": PICKUP_AT,
    "tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 12, 0),
    "passenger_count": 1.0,
    "trip_distance": 2.4,
    "RatecodeID": 1.0,
    "PULocationID": 161,
    "DOLocationID": 237,
    "payment_type": 1,
    "fare_amount": 15.0,
    "tip_amount": 3.0,
    "tolls_amount": 0.0,
    "total_amount": 22.0,
    "_source_file": "yellow_tripdata_2024-01.parquet",
    "_run_id": "test-run",
    "_ingested_at": datetime(2024, 2, 1),
}

ZONE_SCHEMA = "zone_id INT, borough STRING, zone STRING, service_zone STRING"


def use_utc_clock() -> None:
    """Make Python read naive datetimes as UTC, like the Spark session, so hours do not shift."""
    os.environ["TZ"] = "UTC"
    time.tzset()


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """A small local Spark session shared by all tests, with Python and Spark both on UTC."""
    use_utc_clock()
    session = (
        SparkSession.builder.master("local[1]")
        .appName("taxi-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def make_raw_trips(spark: SparkSession) -> Callable[..., DataFrame]:
    """Build raw TLC trips: each argument is a dict of values that differ from a valid trip."""

    def build(*overrides: dict[str, object]) -> DataFrame:
        rows = [{**VALID_RAW_TRIP, **override} for override in overrides]
        return spark.createDataFrame(rows, RAW_TRIP_SCHEMA)

    return build


@pytest.fixture
def make_silver_trips(make_raw_trips: Callable[..., DataFrame]) -> Callable[..., DataFrame]:
    """Build standardised (silver-shaped) trips from overrides of a valid raw trip."""

    def build(*overrides: dict[str, object]) -> DataFrame:
        return standardise_trips(make_raw_trips(*overrides))

    return build


@pytest.fixture
def zones(spark: SparkSession) -> DataFrame:
    """A clean zone lookup with the two zones used by the valid trip."""
    return spark.createDataFrame(
        [
            (161, "Manhattan", "Midtown Center", "Yellow Zone"),
            (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
        ],
        ZONE_SCHEMA,
    )
