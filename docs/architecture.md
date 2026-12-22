# Architecture

## Data flow

```text
CSV files
  -> Unity Catalog landing volume
  -> Auto Loader
  -> Bronze streaming table
  -> Silver materialized view
  -> Gold materialized view
  -> Validation task
```

## Why Medallion architecture?

- **Bronze** preserves the raw source data for replay and debugging.
- **Silver** applies cleaning, deduplication, enrichment, and data-quality rules.
- **Gold** provides business-ready aggregated data for reporting.

## Incremental ingestion

Auto Loader tracks processed files. When a new CSV file arrives, only the new file is loaded. Rerunning the pipeline does not reload the original 100,000 records.

## Data quality

The Silver layer uses Lakeflow expectations:

- `order_id IS NOT NULL`
- `quantity > 0`
- `price >= 0`

Rows that fail these rules are dropped and counted by the pipeline.
