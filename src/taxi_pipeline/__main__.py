"""Run the pipeline locally: `python -m taxi_pipeline --trips ... --zones ... --output ...`."""

import argparse

from pyspark.sql import SparkSession

from taxi_pipeline.pipeline import RawSources, run_pipeline
from taxi_pipeline.storage import FolderTableStore


def parse_arguments() -> argparse.Namespace:
    """Read the input and output locations from the command line."""
    parser = argparse.ArgumentParser(description="NYC taxi bronze/silver/gold pipeline (local run)")
    parser.add_argument("--trips", required=True, help="Trip Parquet file or folder")
    parser.add_argument("--zones", required=True, help="Taxi zone lookup CSV")
    parser.add_argument(
        "--output", default="output", help="Folder for the bronze/silver/gold tables"
    )
    return parser.parse_args()


def create_local_spark() -> SparkSession:
    """Start a local Spark session that keeps timestamps exactly as they are in the files."""
    return (
        SparkSession.builder.master("local[*]")
        .appName("nyc-taxi-lakehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def main() -> None:
    """Run the pipeline on local files and print the row counts."""
    arguments = parse_arguments()
    spark = create_local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    store = FolderTableStore(spark, root=arguments.output)
    sources = RawSources(trips_path=arguments.trips, zones_path=arguments.zones)
    summary = run_pipeline(spark, sources, store)
    print(
        f"Run {summary.run_id}: {summary.bronze_trips} raw trips -> "
        f"{summary.valid_trips} valid, {summary.quarantined_trips} quarantined. "
        f"Gold tables: {', '.join(summary.gold_tables)}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
