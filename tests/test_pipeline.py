"""End-to-end test: raw files in, every bronze, silver and gold table out."""

import csv

from taxi_pipeline.gold import GOLD_TABLES
from taxi_pipeline.pipeline import (
    QUALITY_REPORT_TABLE,
    QUARANTINE_TABLE,
    TRIPS_TABLE,
    RawSources,
    run_pipeline,
)
from taxi_pipeline.storage import FolderTableStore, Layer

RAW_ONLY_COLUMNS = ["_source_file", "_run_id", "_ingested_at"]


def write_raw_files(make_raw_trips, folder):
    """Write 3 good trips, 1 duplicate and 1 bad trip as Parquet, plus a zone lookup CSV."""
    trips = make_raw_trips(
        {},
        {"total_amount": 30.0},
        {"total_amount": 40.0},
        {},
        {"trip_distance": 0.0, "total_amount": 50.0},
    ).drop(*RAW_ONLY_COLUMNS)
    trips.write.parquet(str(folder / "trips"))
    with (folder / "zones.csv").open("w", newline="", encoding="utf-8") as file:
        csv.writer(file).writerows(
            [
                ["LocationID", "Borough", "Zone", "service_zone"],
                [161, "Manhattan", "Midtown Center", "Yellow Zone"],
            ]
        )
    return RawSources(trips_path=str(folder / "trips"), zones_path=str(folder / "zones.csv"))


def test_pipeline_builds_every_layer(spark, make_raw_trips, tmp_path):
    sources = write_raw_files(make_raw_trips, tmp_path)
    store = FolderTableStore(spark, root=str(tmp_path / "output"))

    summary = run_pipeline(spark, sources, store, run_id="run-1")

    assert (summary.bronze_trips, summary.valid_trips, summary.quarantined_trips) == (5, 3, 1)
    assert store.read(Layer.SILVER, QUARANTINE_TABLE).first()["failed_rules"] == [
        "plausible_distance"
    ]
    assert store.read(Layer.SILVER, QUALITY_REPORT_TABLE).count() > 0
    assert store.read(Layer.SILVER, TRIPS_TABLE).first()["_run_id"] == "run-1"
    assert summary.gold_tables == tuple(GOLD_TABLES)
    assert store.read(Layer.GOLD, "daily_kpis").first()["trips"] == 3
