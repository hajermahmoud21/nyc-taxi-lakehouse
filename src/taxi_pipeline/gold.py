"""Gold layer: business-ready tables built from valid silver trips, ready for a dashboard."""

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CARD_PAYMENT = "credit_card"
UNKNOWN_ZONE = "Unknown"


@dataclass(frozen=True)
class SilverTables:
    """The silver tables every gold table is built from."""

    trips: DataFrame
    zones: DataFrame


def build_daily_kpis(silver: SilverTables) -> DataFrame:
    """One row per day: trip count, revenue, averages and the tip rate on card payments.

    The tip rate only uses card trips because cash tips are not recorded by the meter.
    """
    is_card = F.col("payment_type") == CARD_PAYMENT
    card_tips = F.sum(F.when(is_card, F.col("tip_amount")))
    card_fares = F.sum(F.when(is_card, F.col("fare_amount")))
    return (
        silver.trips.groupBy("pickup_date")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
            F.round(F.try_divide(card_tips, card_fares), 4).alias("card_tip_rate"),
        )
        .orderBy("pickup_date")
    )


def build_zone_hourly_demand(silver: SilverTables) -> DataFrame:
    """One row per pick-up zone and hour of the day: trip count and average amount paid."""
    return (
        _with_pickup_zone(silver)
        .groupBy("pickup_borough", "pickup_zone", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
        )
        .orderBy("pickup_borough", "pickup_zone", "pickup_hour")
    )


def build_payment_mix(silver: SilverTables) -> DataFrame:
    """One row per day and payment type: trips, revenue and the share of that day's trips."""
    same_day = Window.partitionBy("pickup_date")
    return (
        silver.trips.groupBy("pickup_date", "payment_type")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
        )
        .withColumn("share_of_trips", F.round(F.col("trips") / F.sum("trips").over(same_day), 4))
        .orderBy("pickup_date", "payment_type")
    )


GOLD_TABLES: dict[str, Callable[[SilverTables], DataFrame]] = {
    "daily_kpis": build_daily_kpis,
    "zone_hourly_demand": build_zone_hourly_demand,
    "payment_mix": build_payment_mix,
}


def _with_pickup_zone(silver: SilverTables) -> DataFrame:
    pickup_zones = silver.zones.select(
        F.col("zone_id").alias("pickup_zone_id"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone"),
    )
    return silver.trips.join(F.broadcast(pickup_zones), "pickup_zone_id", "left").fillna(
        UNKNOWN_ZONE, subset=["pickup_borough", "pickup_zone"]
    )
