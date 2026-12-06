"""Silver layer: typed, renamed and de-duplicated trips, and a clean zone lookup."""

from itertools import chain

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Raw TLC column, clean column name, Spark type.
RAW_TO_CLEAN_TRIP_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("VendorID", "vendor_id", "int"),
    ("tpep_pickup_datetime", "pickup_at", "timestamp"),
    ("tpep_dropoff_datetime", "dropoff_at", "timestamp"),
    ("passenger_count", "passenger_count", "int"),
    ("trip_distance", "trip_distance_miles", "double"),
    ("RatecodeID", "rate_code_id", "int"),
    ("PULocationID", "pickup_zone_id", "int"),
    ("DOLocationID", "dropoff_zone_id", "int"),
    ("payment_type", "payment_type_id", "int"),
    ("fare_amount", "fare_amount", "double"),
    ("tip_amount", "tip_amount", "double"),
    ("tolls_amount", "tolls_amount", "double"),
    ("total_amount", "total_amount", "double"),
)

METADATA_COLUMNS: tuple[str, ...] = ("_source_file", "_run_id", "_ingested_at")

# Payment type codes from the TLC data dictionary.
PAYMENT_TYPE_NAMES: dict[int, str] = {
    0: "flex_fare",
    1: "credit_card",
    2: "cash",
    3: "no_charge",
    4: "dispute",
    5: "unknown",
    6: "voided_trip",
}

# Columns that together identify one trip; the same values twice means a duplicate delivery.
TRIP_KEY_COLUMNS: tuple[str, ...] = (
    "vendor_id",
    "pickup_at",
    "dropoff_at",
    "pickup_zone_id",
    "dropoff_zone_id",
    "total_amount",
)

SECONDS_PER_MINUTE = 60


def standardise_trips(raw_trips: DataFrame) -> DataFrame:
    """Rename raw TLC columns to snake_case, cast them to their types and add derived columns.

    Args:
        raw_trips: Bronze trips with the original TLC column names.

    Returns:
        One row per raw row with clean names, types and the columns from `add_trip_features`.
    """
    typed = raw_trips.select(*_typed_trip_columns(), *METADATA_COLUMNS)
    return add_trip_features(typed)


def add_trip_features(trips: DataFrame) -> DataFrame:
    """Add trip duration, pick-up date and hour, and the readable payment type.

    Args:
        trips: Trips with clean column names.

    Returns:
        `trips` with `trip_duration_minutes`, `pickup_date`, `pickup_hour` and `payment_type`.
    """
    duration_seconds = F.col("dropoff_at").cast("long") - F.col("pickup_at").cast("long")
    return trips.withColumns(
        {
            "trip_duration_minutes": F.round(duration_seconds / SECONDS_PER_MINUTE, 2),
            "pickup_date": F.to_date("pickup_at"),
            "pickup_hour": F.hour("pickup_at"),
            "payment_type": _payment_type_name(F.col("payment_type_id")),
        }
    )


def remove_duplicate_trips(trips: DataFrame) -> DataFrame:
    """Keep a single row for each trip that was delivered more than once.

    Args:
        trips: Standardised trips.

    Returns:
        `trips` with one row per value of `TRIP_KEY_COLUMNS`.
    """
    return trips.dropDuplicates(list(TRIP_KEY_COLUMNS))


def standardise_zones(raw_zones: DataFrame) -> DataFrame:
    """Give the zone lookup clean column names.

    Args:
        raw_zones: Bronze zone lookup with the TLC column names.

    Returns:
        Columns `zone_id`, `borough`, `zone` and `service_zone`.
    """
    return raw_zones.select(
        F.col("LocationID").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        F.col("service_zone"),
    )


def _typed_trip_columns() -> list[Column]:
    return [F.col(raw).cast(kind).alias(clean) for raw, clean, kind in RAW_TO_CLEAN_TRIP_COLUMNS]


def _payment_type_name(payment_type_id: Column) -> Column:
    names = F.create_map(
        *[F.lit(value) for value in chain.from_iterable(PAYMENT_TYPE_NAMES.items())]
    )
    return F.coalesce(names[payment_type_id], F.lit("unknown"))
