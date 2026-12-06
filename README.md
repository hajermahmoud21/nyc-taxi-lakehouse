# NYC Taxi Lakehouse: batch ETL with PySpark and Databricks

An end-to-end batch data pipeline that turns raw NYC taxi trip files into clean, tested,
dashboard-ready tables, using the **medallion architecture** (bronze → silver → gold).

Built with **PySpark**, **Delta Lake** and **Databricks** (Unity Catalog). Tested with **pytest**,
with CI on **GitHub Actions**.

## Why

Raw operational data is never clean. The public NYC TLC trip records include trips that end
before they start, zero-mile trips, negative fares and missing zones. Feeding that straight
into a report gives wrong numbers. This pipeline:

- keeps an untouched copy of the raw data (bronze), so every run can be audited and replayed
- cleans, types and de-duplicates the trips, and **quarantines bad rows with the reason**
  instead of silently dropping them (silver)
- publishes a **data-quality report** on every run
- builds business tables for a dashboard: daily KPIs, demand by zone and hour, payment mix (gold)

## Architecture

```mermaid
flowchart LR
    A[Raw TLC Parquet files<br/>+ zone lookup CSV] --> B[Bronze<br/>raw copy + run id,<br/>source file, load time]
    B --> C[Silver: standardise<br/>snake_case, types,<br/>duration, payment names]
    C --> D[De-duplicate]
    D --> E{Quality rules}
    E -->|pass| F[silver_trips]
    E -->|fail| G[silver_trips_quarantine<br/>with failed_rules]
    E --> H[silver_quality_report]
    F --> I[gold_daily_kpis]
    F --> J[gold_zone_hourly_demand]
    F --> K[gold_payment_mix]
    I & J & K --> L[Power BI /<br/>Databricks SQL dashboard]
```

## Tables

| Layer | Table | One row per |
|---|---|---|
| Bronze | `bronze_trips` | raw trip as delivered, plus `_source_file`, `_run_id`, `_ingested_at` |
| Bronze | `bronze_zones` | zone in the official lookup |
| Silver | `silver_trips` | valid, de-duplicated trip with clean names and types |
| Silver | `silver_trips_quarantine` | rejected trip, with the list of rules it broke |
| Silver | `silver_quality_report` | quality rule, with failed rows and failure rate for the run |
| Silver | `silver_zones` | zone, with clean column names |
| Gold | `gold_daily_kpis` | day: trips, revenue, average fare, distance, duration, card tip rate |
| Gold | `gold_zone_hourly_demand` | pick-up zone and hour: trips and average amount |
| Gold | `gold_payment_mix` | day and payment type: trips, revenue, share of trips |

## Data-quality rules

| Rule | A valid trip… |
|---|---|
| `dropoff_after_pickup` | ends after it starts |
| `plausible_duration` | lasts between 1 and 300 minutes |
| `plausible_distance` | covers more than 0 and at most 200 miles |
| `non_negative_amounts` | has no negative fare or total |
| `plausible_passenger_count` | has 1–9 passengers, or none recorded |
| `zones_present` | has a pick-up and a drop-off zone |

Rules are plain data (`QualityRule` objects in `quality.py`), so adding one is a single entry.
A missing value counts as a broken rule, so nulls can never slip through.

## Results on the sample data

Running the pipeline on the included synthetic sample (`data/sample/`):

```
Run 20261206T124601Z: 5050 raw trips -> 4846 valid, 154 quarantined.
Gold tables: daily_kpis, zone_hourly_demand, payment_mix
```

50 duplicate deliveries were removed, and every quarantined row records why it was rejected.

## Run it locally

Requirements: Python 3.11+ and Java 17 or 21.

```bash
pip install -e ".[dev]"

# Optional: regenerate the synthetic sample
python scripts/generate_sample_data.py --output data/sample --trips 5000

python -m taxi_pipeline \
  --trips data/sample/yellow_tripdata \
  --zones data/sample/taxi_zone_lookup.csv \
  --output output

pytest -q
```

Locally the tables are written as Parquet folders under `output/<layer>/<table>`.

## Run it on Databricks (Free Edition works)

1. **Get the real data** from the [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
   page: a few monthly *Yellow Taxi Trip Records* Parquet files from the same year, and the
   *Taxi Zone Lookup Table* CSV.
2. **Create a schema and a volume** in a SQL editor:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.nyc_taxi;
   CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi.raw;
   ```
3. **Upload the files** in Catalog Explorer to the volume: the Parquet files into a
   `yellow_tripdata/` folder, and `taxi_zone_lookup.csv` next to it.
4. **Add this repository** as a Git folder (Workspace → Create → Git folder).
5. **Open `notebooks/run_pipeline.py`**, check the widgets (catalog, schema, paths) and run all.

The tables are written as Delta tables named `workspace.nyc_taxi.<layer>_<table>`.

## Dashboard

`sql/dashboard_queries.sql` holds ready-made queries for the dashboard: daily trips and revenue,
busiest zones, demand by hour, payment mix and data quality. Use them in a Databricks SQL
dashboard, or connect **Power BI** to the gold tables with the Azure Databricks connector
(SQL warehouse → Connection details).

## Project structure

```
src/taxi_pipeline/
  bronze.py      raw files → bronze, with ingestion metadata
  silver.py      renaming, typing, derived columns, de-duplication
  quality.py     quality rules, valid/quarantine split, quality report
  gold.py        business tables for the dashboard
  storage.py     local folders or Unity Catalog tables, behind one interface
  pipeline.py    runs the layers in order and returns row counts
  __main__.py    local command-line entry point
notebooks/run_pipeline.py   Databricks entry point
scripts/generate_sample_data.py   synthetic sample in the TLC format
sql/dashboard_queries.sql   dashboard queries
tests/          unit tests per layer and an end-to-end test
```

## Design choices

- **Storage behind an interface.** The same pipeline code writes Parquet folders locally and
  Delta tables in Unity Catalog on Databricks; only the `TableStore` changes.
- **Each layer is read back before the next one is built,** so any layer can be rebuilt alone.
- **Quarantine instead of delete.** Bad rows are kept with their failed rules, so data issues
  can be reported back to the source.
- **Small, single-purpose functions** with docstrings, and lookup tables instead of long
  `if/elif` chains (payment types, quality rules, gold tables).

## Data source

Trip data: NYC Taxi & Limousine Commission (TLC) Trip Record Data. The sample in
`data/sample/` is synthetic, generated in the same format, with a subset of the official zones.
