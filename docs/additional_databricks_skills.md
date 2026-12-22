# Additional Databricks Skills Practiced

## Delta Lake optimization

- Inspected Delta table files with `DESCRIBE DETAIL`
- Ran `OPTIMIZE` and `OPTIMIZE FULL`
- Enabled Liquid Clustering on `category` and `order_date`
- Used `VACUUM ... DRY RUN` to preview old files without deleting them

## CDC and SCD Type 2

- Captured customer insert and update changes
- Classified records as new, changed, or unchanged
- Closed the old customer version with `MERGE`
- Inserted the new current version
- Queried current and point-in-time customer history

## Structured Streaming

- Used a Delta table as a streaming source
- Used `readStream` and `writeStream`
- Used checkpoints to process only new orders
- Used `availableNow=True` for incremental scheduled processing
- Built 10-minute event-time window aggregations with a watermark

## Unity Catalog security

- Checked explicit grants with `SHOW GRANTS`
- Applied a row filter to show only IT employees
- Applied a column mask to hide salary values
- Removed both controls and verified the stored data was unchanged
- Learned `GRANT`, `REVOKE`, least privilege, groups, service principals, dynamic views, ABAC policies, lineage, and audit logs
