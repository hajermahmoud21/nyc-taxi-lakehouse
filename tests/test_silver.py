"""Tests for renaming, typing, derived columns and de-duplication of trips."""

from datetime import datetime

import pytest

from taxi_pipeline.silver import remove_duplicate_trips, standardise_trips


def test_standardise_trips_uses_clean_column_names(make_raw_trips):
    trips = standardise_trips(make_raw_trips({}))

    assert {"vendor_id", "pickup_at", "pickup_zone_id", "trip_distance_miles"} <= set(trips.columns)
    assert "tpep_pickup_datetime" not in trips.columns


def test_passenger_count_becomes_an_integer(make_silver_trips):
    trips = make_silver_trips({"passenger_count": 2.0})

    assert dict(trips.dtypes)["passenger_count"] == "int"
    assert trips.first()["passenger_count"] == 2


def test_trip_duration_is_measured_in_minutes(make_silver_trips):
    trips = make_silver_trips({"tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 10, 30)})

    assert trips.first()["trip_duration_minutes"] == 10.5


def test_pickup_date_and_hour_come_from_pickup_time(make_silver_trips):
    trip = make_silver_trips({}).first()

    assert trip["pickup_date"].isoformat() == "2024-01-15"
    assert trip["pickup_hour"] == 8


@pytest.mark.parametrize(
    ("payment_type_id", "expected_name"),
    [(1, "credit_card"), (2, "cash"), (4, "dispute"), (99, "unknown")],
)
def test_payment_type_id_is_translated_to_a_name(make_silver_trips, payment_type_id, expected_name):
    trip = make_silver_trips({"payment_type": payment_type_id}).first()

    assert trip["payment_type"] == expected_name


def test_duplicate_trips_are_kept_once(make_silver_trips):
    trips = make_silver_trips({}, {}, {"total_amount": 30.0})

    assert remove_duplicate_trips(trips).count() == 2
