"""Bronze layer: the raw NYC TLC files, loaded as delivered, plus where and when they were loaded."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAW_ZONE_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"


def read_raw_trips(spark: SparkSession, path: str) -> DataFrame:
    """Read the raw yellow-taxi Parquet files and keep the name of the file each row came from.

    Args:
        spark: Active Spark session.
        path: A Parquet file, or a folder holding one file per month.

    Returns:
        Every raw column unchanged, plus `_source_file`.
    """
    return spark.read.parquet(path).select("*", F.col("_metadata.file_path").alias("_source_file"))


def read_zone_lookup(spark: SparkSession, path: str) -> DataFrame:
    """Read the official taxi zone lookup CSV (one row per zone id).

    Args:
        spark: Active Spark session.
        path: Location of `taxi_zone_lookup.csv`.

    Returns:
        The raw zone columns as published by the TLC.
    """
    return spark.read.schema(RAW_ZONE_SCHEMA).option("header", True).csv(path)


def add_ingestion_metadata(frame: DataFrame, run_id: str) -> DataFrame:
    """Stamp each row with the pipeline run that loaded it and the load time.

    Args:
        frame: Raw rows to stamp.
        run_id: Identifier of the current pipeline run.

    Returns:
        `frame` with `_run_id` and `_ingested_at` columns added.
    """
    return frame.withColumns({"_run_id": F.lit(run_id), "_ingested_at": F.current_timestamp()})
