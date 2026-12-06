"""Runs the whole pipeline: raw files to bronze, bronze to silver, silver to gold."""

from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from taxi_pipeline.bronze import add_ingestion_metadata, read_raw_trips, read_zone_lookup
from taxi_pipeline.gold import GOLD_TABLES, SilverTables
from taxi_pipeline.quality import check_trips, quarantined_rows, summarise_quality, valid_rows
from taxi_pipeline.silver import remove_duplicate_trips, standardise_trips, standardise_zones
from taxi_pipeline.storage import Layer, TableStore

TRIPS_TABLE = "trips"
ZONES_TABLE = "zones"
QUARANTINE_TABLE = "trips_quarantine"
QUALITY_REPORT_TABLE = "quality_report"


@dataclass(frozen=True)
class RawSources:
    """Where the raw input files are.

    Attributes:
        trips_path: Yellow-taxi Parquet file, or a folder of monthly files.
        zones_path: The taxi zone lookup CSV.
    """

    trips_path: str
    zones_path: str


@dataclass(frozen=True)
class RunSummary:
    """Row counts of one pipeline run, for logging and checks."""

    run_id: str
    bronze_trips: int
    valid_trips: int
    quarantined_trips: int
    gold_tables: tuple[str, ...]


def new_run_id() -> str:
    """Return a run identifier based on the current UTC time, e.g. `20261206T123000Z`."""
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def run_pipeline(
    spark: SparkSession, sources: RawSources, store: TableStore, run_id: str | None = None
) -> RunSummary:
    """Load the raw files and build every bronze, silver and gold table.

    Each layer is read back from the store before the next one is built, so every
    layer can also be rebuilt on its own.

    Args:
        spark: Active Spark session.
        sources: Location of the raw files.
        store: Where the tables are written.
        run_id: Identifier of this run; a time-based one is created when omitted.

    Returns:
        Row counts for the run.
    """
    run_id = run_id or new_run_id()
    store.prepare()
    load_bronze(spark, sources, store, run_id)
    build_silver(store, run_id)
    gold_tables = build_gold(store)
    return RunSummary(
        run_id=run_id,
        bronze_trips=store.read(Layer.BRONZE, TRIPS_TABLE).count(),
        valid_trips=store.read(Layer.SILVER, TRIPS_TABLE).count(),
        quarantined_trips=store.read(Layer.SILVER, QUARANTINE_TABLE).count(),
        gold_tables=gold_tables,
    )


def load_bronze(spark: SparkSession, sources: RawSources, store: TableStore, run_id: str) -> None:
    """Copy the raw trips and zone lookup into bronze, stamped with the run id and load time."""
    trips = add_ingestion_metadata(read_raw_trips(spark, sources.trips_path), run_id)
    zones = add_ingestion_metadata(read_zone_lookup(spark, sources.zones_path), run_id)
    store.write(trips, Layer.BRONZE, TRIPS_TABLE)
    store.write(zones, Layer.BRONZE, ZONES_TABLE)


def build_silver(store: TableStore, run_id: str) -> None:
    """Clean the bronze trips, split them into valid and quarantined rows, and write the report."""
    trips = remove_duplicate_trips(standardise_trips(store.read(Layer.BRONZE, TRIPS_TABLE)))
    checked = check_trips(trips)
    store.write(valid_rows(checked), Layer.SILVER, TRIPS_TABLE)
    store.write(quarantined_rows(checked), Layer.SILVER, QUARANTINE_TABLE)
    store.write(summarise_quality(checked, run_id), Layer.SILVER, QUALITY_REPORT_TABLE)
    store.write(standardise_zones(store.read(Layer.BRONZE, ZONES_TABLE)), Layer.SILVER, ZONES_TABLE)


def build_gold(store: TableStore) -> tuple[str, ...]:
    """Build every gold table from the silver trips and zones.

    Returns:
        The names of the gold tables written.
    """
    silver = SilverTables(
        trips=store.read(Layer.SILVER, TRIPS_TABLE), zones=store.read(Layer.SILVER, ZONES_TABLE)
    )
    for table_name, build_table in GOLD_TABLES.items():
        store.write(build_table(silver), Layer.GOLD, table_name)
    return tuple(GOLD_TABLES)
