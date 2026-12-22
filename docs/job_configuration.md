# Databricks Job Configuration

## Job

- **Job name:** `sales_lakeflow_daily_job`
- **Task 1:** `run_sales_lakeflow`
  - Type: Pipeline
  - Pipeline: `sales_lakeflow_pipeline`
  - Full refresh: unchecked for incremental daily processing
  - Retries: 5-minute delay, maximum 2 retries (3 total attempts)
- **Task 2:** `validate_sales_data`
  - Type: Notebook
  - Notebook: `sales_validation`
  - Compute: Serverless
  - Depends on: `run_sales_lakeflow`
  - Run if dependencies: All succeeded

## Triggers

- Daily schedule: **08:00 Asia/Kolkata**
- File-arrival trigger: `/Volumes/workspace/bronze/landing_files/`

## Notifications

- Email notification on final Job failure
- Skipped and canceled run notifications muted

## Verified run

A manual multi-task run succeeded in 1 minute 27 seconds:

- Pipeline task: 1 minute 15 seconds
- Validation task: 11 seconds
- Bronze rows: 100,003
- Silver rows: 100,003
- Gold rows: 4
