"""Where pipeline tables live: local folders for development, a Databricks catalog in the cloud."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession


class Layer(StrEnum):
    """Medallion layers, from raw data to business-ready tables."""

    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"


class TableStore(Protocol):
    """Reads and writes pipeline tables, addressed by layer and table name."""

    def prepare(self) -> None:
        """Create whatever the store needs before the first write."""

    def write(self, frame: DataFrame, layer: Layer, table: str) -> None:
        """Replace the content of a table with `frame`."""

    def read(self, layer: Layer, table: str) -> DataFrame:
        """Return the current content of a table."""


@dataclass(frozen=True)
class FolderTableStore:
    """Stores each table as files under `<root>/<layer>/<table>`. Used for local runs and tests."""

    spark: SparkSession
    root: str
    file_format: str = "parquet"

    def prepare(self) -> None:
        """Nothing to create: Spark makes the folders when it writes."""

    def write(self, frame: DataFrame, layer: Layer, table: str) -> None:
        """Overwrite the table's folder with `frame`."""
        frame.write.mode("overwrite").format(self.file_format).save(self._location(layer, table))

    def read(self, layer: Layer, table: str) -> DataFrame:
        """Load the table from its folder."""
        return self.spark.read.format(self.file_format).load(self._location(layer, table))

    def _location(self, layer: Layer, table: str) -> str:
        return f"{self.root.rstrip('/')}/{layer}/{table}"


@dataclass(frozen=True)
class CatalogTableStore:
    """Stores each table as a Delta table named `<catalog>.<schema>.<layer>_<table>`.

    Used on Databricks, so the tables show up in Unity Catalog and can be queried
    from a SQL warehouse or Power BI.
    """

    spark: SparkSession
    catalog: str
    schema: str

    def prepare(self) -> None:
        """Create the schema if it does not exist yet."""
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{self.catalog}`.`{self.schema}`")

    def write(self, frame: DataFrame, layer: Layer, table: str) -> None:
        """Overwrite the Delta table with `frame`, allowing its schema to change."""
        (
            frame.write.mode("overwrite")
            .format("delta")
            .option("overwriteSchema", "true")
            .saveAsTable(self._table_name(layer, table))
        )

    def read(self, layer: Layer, table: str) -> DataFrame:
        """Load the Delta table."""
        return self.spark.table(self._table_name(layer, table))

    def _table_name(self, layer: Layer, table: str) -> str:
        return f"`{self.catalog}`.`{self.schema}`.`{layer}_{table}`"
