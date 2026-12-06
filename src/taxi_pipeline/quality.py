"""Data-quality rules for trips: which rows are valid, which go to quarantine, and a report."""

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

FAILED_RULES_COLUMN = "failed_rules"

MIN_TRIP_MINUTES = 1
MAX_TRIP_MINUTES = 300
MAX_TRIP_MILES = 200
MIN_PASSENGERS = 1
MAX_PASSENGERS = 9


@dataclass(frozen=True)
class QualityRule:
    """A check that every valid trip must pass.

    Attributes:
        name: Short identifier written to `failed_rules` when a row breaks the rule.
        description: Plain-language explanation shown in the quality report.
        condition: Builds the Spark condition that is true for a valid row.
    """

    name: str
    description: str
    condition: Callable[[], Column]


TRIP_RULES: tuple[QualityRule, ...] = (
    QualityRule(
        name="dropoff_after_pickup",
        description="Drop-off time is later than pick-up time",
        condition=lambda: F.col("dropoff_at") > F.col("pickup_at"),
    ),
    QualityRule(
        name="plausible_duration",
        description=f"Trip lasts between {MIN_TRIP_MINUTES} and {MAX_TRIP_MINUTES} minutes",
        condition=lambda: F.col("trip_duration_minutes").between(
            MIN_TRIP_MINUTES, MAX_TRIP_MINUTES
        ),
    ),
    QualityRule(
        name="plausible_distance",
        description=f"Distance is above 0 and at most {MAX_TRIP_MILES} miles",
        condition=lambda: (F.col("trip_distance_miles") > 0)
        & (F.col("trip_distance_miles") <= MAX_TRIP_MILES),
    ),
    QualityRule(
        name="non_negative_amounts",
        description="Fare and total amount are not negative",
        condition=lambda: (F.col("fare_amount") >= 0) & (F.col("total_amount") >= 0),
    ),
    QualityRule(
        name="plausible_passenger_count",
        description=f"Passenger count is missing or between {MIN_PASSENGERS} and {MAX_PASSENGERS}",
        condition=lambda: F.col("passenger_count").isNull()
        | F.col("passenger_count").between(MIN_PASSENGERS, MAX_PASSENGERS),
    ),
    QualityRule(
        name="zones_present",
        description="Pick-up and drop-off zones are filled in",
        condition=lambda: F.col("pickup_zone_id").isNotNull()
        & F.col("dropoff_zone_id").isNotNull(),
    ),
)


def check_trips(trips: DataFrame, rules: tuple[QualityRule, ...] = TRIP_RULES) -> DataFrame:
    """List, for each row, the name of every rule it breaks.

    A rule whose condition cannot be evaluated because a value is missing counts as broken.

    Args:
        trips: Standardised trips.
        rules: Rules to apply.

    Returns:
        `trips` with a `failed_rules` array column, empty for valid rows.
    """
    failures = [
        F.when(~F.coalesce(rule.condition(), F.lit(False)), F.lit(rule.name)) for rule in rules
    ]
    return trips.withColumn(
        FAILED_RULES_COLUMN, F.filter(F.array(*failures), lambda name: name.isNotNull())
    )


def valid_rows(checked_trips: DataFrame) -> DataFrame:
    """Return the trips that passed every rule, without the `failed_rules` column."""
    return checked_trips.where(F.size(FAILED_RULES_COLUMN) == 0).drop(FAILED_RULES_COLUMN)


def quarantined_rows(checked_trips: DataFrame) -> DataFrame:
    """Return the trips that broke at least one rule, keeping `failed_rules` for investigation."""
    return checked_trips.where(F.size(FAILED_RULES_COLUMN) > 0)


def summarise_quality(
    checked_trips: DataFrame, run_id: str, rules: tuple[QualityRule, ...] = TRIP_RULES
) -> DataFrame:
    """Build the quality report: one row per rule with how many rows broke it.

    Args:
        checked_trips: Output of `check_trips`.
        run_id: Identifier of the current pipeline run.
        rules: The rules that were applied, so rules nobody broke still appear with 0.

    Returns:
        Columns `rule_name`, `description`, `failed_rows`, `checked_rows`, `failure_rate`,
        `run_id` and `checked_at`.
    """
    checked_count = checked_trips.count()
    failure_counts = (
        checked_trips.select(F.explode(FAILED_RULES_COLUMN).alias("rule_name"))
        .groupBy("rule_name")
        .agg(F.count("*").alias("failed_rows"))
    )
    rule_list = checked_trips.sparkSession.createDataFrame(
        [(rule.name, rule.description) for rule in rules], "rule_name STRING, description STRING"
    )
    return (
        rule_list.join(failure_counts, "rule_name", "left")
        .fillna(0, subset=["failed_rows"])
        .withColumns(
            {
                "checked_rows": F.lit(checked_count),
                "failure_rate": F.round(
                    F.coalesce(F.try_divide("failed_rows", F.lit(checked_count)), F.lit(0.0)), 4
                ),
                "run_id": F.lit(run_id),
                "checked_at": F.current_timestamp(),
            }
        )
    )
