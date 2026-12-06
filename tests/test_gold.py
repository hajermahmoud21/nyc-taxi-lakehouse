"""Tests for the gold tables built from valid silver trips."""

from taxi_pipeline.gold import (
    UNKNOWN_ZONE,
    SilverTables,
    build_daily_kpis,
    build_payment_mix,
    build_zone_hourly_demand,
)

CARD_TRIP = {"payment_type": 1, "fare_amount": 10.0, "tip_amount": 2.0, "total_amount": 16.0}
CASH_TRIP = {"payment_type": 2, "fare_amount": 20.0, "tip_amount": 0.0, "total_amount": 24.0}


def test_daily_kpis_add_up_trips_and_revenue(make_silver_trips, zones):
    silver = SilverTables(trips=make_silver_trips(CARD_TRIP, CASH_TRIP), zones=zones)

    day = build_daily_kpis(silver).first()

    assert day["trips"] == 2
    assert day["revenue"] == 40.0
    assert day["avg_fare"] == 15.0


def test_card_tip_rate_ignores_cash_trips(make_silver_trips, zones):
    silver = SilverTables(trips=make_silver_trips(CARD_TRIP, CASH_TRIP), zones=zones)

    assert build_daily_kpis(silver).first()["card_tip_rate"] == 0.2


def test_payment_mix_shares_add_up_to_one_per_day(make_silver_trips, zones):
    silver = SilverTables(trips=make_silver_trips(CARD_TRIP, CARD_TRIP, CASH_TRIP), zones=zones)

    shares = {
        row["payment_type"]: row["share_of_trips"] for row in build_payment_mix(silver).collect()
    }

    assert shares == {"credit_card": 0.6667, "cash": 0.3333}


def test_zone_demand_uses_zone_names(make_silver_trips, zones):
    silver = SilverTables(trips=make_silver_trips({}, {}), zones=zones)

    row = build_zone_hourly_demand(silver).first()

    assert (row["pickup_borough"], row["pickup_zone"], row["pickup_hour"]) == (
        "Manhattan",
        "Midtown Center",
        8,
    )
    assert row["trips"] == 2


def test_zone_missing_from_lookup_is_reported_as_unknown(make_silver_trips, zones):
    silver = SilverTables(trips=make_silver_trips({"PULocationID": 999}), zones=zones)

    row = build_zone_hourly_demand(silver).first()

    assert (row["pickup_borough"], row["pickup_zone"]) == (UNKNOWN_ZONE, UNKNOWN_ZONE)
