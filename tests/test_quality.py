"""Tests for the trip quality rules, the valid/quarantine split and the quality report."""

from datetime import datetime

import pytest

from taxi_pipeline.quality import (
    FAILED_RULES_COLUMN,
    TRIP_RULES,
    check_trips,
    quarantined_rows,
    summarise_quality,
    valid_rows,
)


def test_valid_trip_breaks_no_rule(make_silver_trips):
    checked = check_trips(make_silver_trips({}))

    assert checked.first()[FAILED_RULES_COLUMN] == []


@pytest.mark.parametrize(
    ("override", "broken_rule"),
    [
        ({"tpep_dropoff_datetime": datetime(2024, 1, 15, 7, 55)}, "dropoff_after_pickup"),
        ({"tpep_dropoff_datetime": datetime(2024, 1, 15, 8, 0, 30)}, "plausible_duration"),
        ({"tpep_dropoff_datetime": datetime(2024, 1, 15, 16, 0)}, "plausible_duration"),
        ({"trip_distance": 0.0}, "plausible_distance"),
        ({"trip_distance": 500.0}, "plausible_distance"),
        ({"fare_amount": -15.0}, "non_negative_amounts"),
        ({"total_amount": -22.0}, "non_negative_amounts"),
        ({"passenger_count": 0.0}, "plausible_passenger_count"),
        ({"passenger_count": 12.0}, "plausible_passenger_count"),
        ({"PULocationID": None}, "zones_present"),
        ({"DOLocationID": None}, "zones_present"),
    ],
)
def test_rule_catches_bad_trip(make_silver_trips, override, broken_rule):
    checked = check_trips(make_silver_trips(override))

    assert broken_rule in checked.first()[FAILED_RULES_COLUMN]


def test_missing_value_counts_as_broken_rule(make_silver_trips):
    checked = check_trips(make_silver_trips({"fare_amount": None}))

    assert checked.first()[FAILED_RULES_COLUMN] == ["non_negative_amounts"]


def test_missing_passenger_count_is_allowed(make_silver_trips):
    checked = check_trips(make_silver_trips({"passenger_count": None}))

    assert checked.first()[FAILED_RULES_COLUMN] == []


def test_trips_are_split_into_valid_and_quarantined(make_silver_trips):
    checked = check_trips(make_silver_trips({}, {}, {"trip_distance": 0.0}))

    assert valid_rows(checked).count() == 2
    assert FAILED_RULES_COLUMN not in valid_rows(checked).columns
    assert quarantined_rows(checked).count() == 1


def test_quality_report_lists_every_rule_with_its_failures(make_silver_trips):
    checked = check_trips(make_silver_trips({}, {}, {}, {"trip_distance": 0.0}))

    report = {row["rule_name"]: row for row in summarise_quality(checked, "run-1").collect()}

    assert set(report) == {rule.name for rule in TRIP_RULES}
    assert report["plausible_distance"]["failed_rows"] == 1
    assert report["plausible_distance"]["failure_rate"] == 0.25
    assert report["zones_present"]["failed_rows"] == 0
    assert report["zones_present"]["checked_rows"] == 4
