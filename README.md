# Databricks Sales Pipeline

An end-to-end sales data pipeline built with Databricks, Auto Loader, Delta Lake, Unity Catalog, Lakeflow Declarative Pipelines, and Databricks Jobs.

The pipeline ingests sales CSV files incrementally, cleans and enriches the data using Medallion architecture, creates a category-level revenue summary, validates the result, and runs automatically on a schedule or when a new file arrives.

![Project architecture](assets/architecture.png)

## Project highlights

- Processed an initial sales dataset of **100,000 records**
- Used **Auto Loader** with checkpoints to load only new files and prevent duplicate ingestion
- Built **Bronze, Silver, and Gold** layers using Delta tables and materialized views
- Applied data-quality expectations for valid order IDs, quantities, and prices
- Created a Gold category summary; Electronics generated the highest revenue
- Added a **daily 08:00 IST schedule** and a **file-arrival trigger**
- Configured retries and failure notifications
- Added a dependent validation task to verify Bronze, Silver, and Gold row counts
- Verified incremental loading with a 3-record test file: Bronze and Silver increased from 100,000 to **100,003 rows** without duplicating existing data
- Connected Databricks to GitHub using Git folders and a feature branch

## Architecture

```text
Sales CSV files
      |
      v
Unity Catalog Volume: workspace.bronze.landing_files
      |
      v
Auto Loader
      |
      v
Bronze streaming table: workspace.default.sales_bronze_lakeflow
      |
      v
Silver materialized view: workspace.default.sales_silver_lakeflow
      |
      v
Gold materialized view: workspace.default.sales_gold_lakeflow
      |
      v
Validation task

Databricks Job: sales_lakeflow_daily_job
  - Daily schedule: 08:00 Asia/Kolkata
  - File-arrival trigger on the landing volume
  - Pipeline task followed by validation task
  - Retries and failure notification
```

## Medallion layers

### Bronze

Raw sales records loaded incrementally from CSV files in a Unity Catalog volume using Auto Loader.

### Silver

Cleaned and enriched sales data:

- Duplicate `order_id` values removed
- Missing regions filled with `Unknown`
- `revenue = quantity * price`
- `order_year` and `order_month` derived from `order_date`
- Data-quality expectations applied with `expect_or_drop`

### Gold

Category-wise business summary containing:

- Total orders
- Total quantity
- Total revenue
- Average revenue

## Repository structure

```text
databricks-sales-pipeline/
|-- README.md
|-- .gitignore
|-- assets/
|   `-- architecture.png
|-- docs/
|   |-- architecture.md
|   |-- additional_databricks_skills.md
|   |-- interview_explanation.md
|   `-- job_configuration.md
|-- sample_data/
|   `-- sales_new.csv
`-- src/
    |-- lakeflow_pipeline.py
    |-- notebook_pipeline.py
    `-- validation.py
```

## Source files

- [`src/lakeflow_pipeline.py`](src/lakeflow_pipeline.py) — final Lakeflow Declarative Pipeline definitions
- [`src/notebook_pipeline.py`](src/notebook_pipeline.py) — imperative Notebook version used to learn each step
- [`src/validation.py`](src/validation.py) — row-count validation logic

## Databricks objects

| Object | Name |
|---|---|
| Landing volume | `workspace.bronze.landing_files` |
| Checkpoint volume | `workspace.bronze.checkpoints` |
| Lakeflow pipeline | `sales_lakeflow_pipeline` |
| Bronze dataset | `workspace.default.sales_bronze_lakeflow` |
| Silver dataset | `workspace.default.sales_silver_lakeflow` |
| Gold dataset | `workspace.default.sales_gold_lakeflow` |
| Job | `sales_lakeflow_daily_job` |
| Validation notebook | `sales_validation` |

## Verified results

Initial load:

- Bronze: 100,000 rows
- Silver: 100,000 rows
- Gold: 4 category rows
- Electronics total revenue: 2,074,774,000

After uploading the 3-record incremental test file:

- Bronze: 100,003 rows
- Silver: 100,003 rows
- Gold: 4 category rows
- Validation passed successfully

## Technologies

- Databricks Free Edition
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Auto Loader
- Lakeflow Declarative Pipelines
- Databricks Jobs
- SQL
- Git and GitHub

## Additional Databricks skills practiced

Beyond the main sales pipeline, I also practiced:

- Delta Lake optimization, Liquid Clustering, `OPTIMIZE`, and `VACUUM DRY RUN`
- CDC and SCD Type 2 history tracking
- Structured Streaming with checkpoints, event-time windows, and watermarks
- Unity Catalog grants, row filters, and column masks

See [`docs/additional_databricks_skills.md`](docs/additional_databricks_skills.md) for details.

## Author

**Hemanth**  
GitHub: [hemanth-data-engineer](https://github.com/hemanth-data-engineer)
