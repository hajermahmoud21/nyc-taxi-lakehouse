# Upwork portfolio entry

**Project title**
End-to-end ETL Pipeline with Data-Quality Checks (PySpark, Databricks, Delta Lake)

**Your role**
Data Engineer (solo project)

**Project description**
Built a batch data pipeline that turns raw NYC taxi trip files into clean, dashboard-ready
tables, using the medallion architecture (bronze, silver, gold) on Databricks.

- Problem: raw trip data contains duplicates, impossible trips, negative fares and missing
  zones, which make reports wrong.
- Solution: PySpark pipeline that keeps a raw copy, cleans and de-duplicates the data, checks
  every row against 6 quality rules, quarantines bad rows with the reason, and builds daily
  KPI, zone demand and payment tables for a Power BI dashboard.
- Result: a repeatable, tested pipeline (31 automated tests, CI on GitHub Actions) with a
  data-quality report on every run.

**Skills**
PySpark · Databricks Platform · ETL Pipeline · SQL · Python

**Content to add**
1. Architecture diagram (screenshot of the diagram in the README)
2. Screenshot of the data-quality report table in Databricks
3. Screenshot of the Power BI or Databricks SQL dashboard
4. Link to the GitHub repository
