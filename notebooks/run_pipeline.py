# Databricks notebook source
# MAGIC %md
# MAGIC # NYC Taxi Lakehouse pipeline
# MAGIC
# MAGIC Loads the raw NYC TLC yellow-taxi files from a Unity Catalog volume and writes
# MAGIC bronze, silver and gold Delta tables to `<catalog>.<schema>`.
# MAGIC
# MAGIC Run this notebook from a Databricks Git folder that holds the whole repository,
# MAGIC so the `src/` package can be imported.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "nyc_taxi")
dbutils.widgets.text("trips_path", "/Volumes/workspace/nyc_taxi/raw/yellow_tripdata/")
dbutils.widgets.text("zones_path", "/Volumes/workspace/nyc_taxi/raw/taxi_zone_lookup.csv")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from taxi_pipeline.pipeline import RawSources, run_pipeline
from taxi_pipeline.storage import CatalogTableStore

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

store = CatalogTableStore(spark, catalog=catalog, schema=schema)
sources = RawSources(
    trips_path=dbutils.widgets.get("trips_path"),
    zones_path=dbutils.widgets.get("zones_path"),
)
summary = run_pipeline(spark, sources, store)
print(summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data-quality report

# COMMAND ----------

display(spark.table(f"`{catalog}`.`{schema}`.silver_quality_report").orderBy("rule_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily KPIs

# COMMAND ----------

display(spark.table(f"`{catalog}`.`{schema}`.gold_daily_kpis"))
