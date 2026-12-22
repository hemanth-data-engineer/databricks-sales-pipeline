# Interview Explanation

## Short answer

I built an end-to-end sales data pipeline in Databricks using Medallion architecture. Sales CSV files land in a Unity Catalog volume. Auto Loader loads only new files into a Bronze streaming table. The Silver layer cleans the data and applies data-quality rules. The Gold layer creates a category-wise sales summary. A Databricks Job runs the pipeline daily and also when a new file arrives, then a validation task checks the row counts. I also connected Databricks to GitHub for version control.

## Detailed answer

1. I generated a sales dataset with 100,000 records and analyzed it locally with PySpark.
2. In Databricks, I created Bronze, Silver, and Gold schemas in Unity Catalog and uploaded the CSV file to a landing volume.
3. I first built the pipeline in a Notebook using Auto Loader with a checkpoint, so rerunning it did not create duplicates.
4. In Silver, I removed duplicate order IDs, filled missing regions with `Unknown`, and added revenue, year, and month columns.
5. In Gold, I grouped sales by category. Electronics had the highest revenue.
6. I rebuilt the flow as a Lakeflow Declarative Pipeline with a Bronze streaming table, Silver and Gold materialized views, and three data-quality expectations.
7. I scheduled the pipeline with a Databricks Job at 08:00 IST, added a file-arrival trigger, retries, and failure notifications.
8. A 3-record test file triggered an incremental run and increased Bronze and Silver from 100,000 to 100,003 rows.
9. A validation task checks that Bronze equals Silver and Gold contains four category rows.
10. I connected Databricks to GitHub using Git folders and a feature branch.
