"""Validation logic for the Lakeflow sales pipeline.

Run in a Databricks Python Notebook on Serverless compute as the
validate_sales_data task after the pipeline task succeeds.
"""

bronze_count = spark.table("workspace.default.sales_bronze_lakeflow").count()
silver_count = spark.table("workspace.default.sales_silver_lakeflow").count()
gold_count = spark.table("workspace.default.sales_gold_lakeflow").count()

print("Bronze rows:", bronze_count)
print("Silver rows:", silver_count)
print("Gold rows:", gold_count)

assert bronze_count == silver_count, "Bronze and Silver counts are different"
assert gold_count == 4, "Gold should have 4 category rows"

print("Sales data validation passed successfully")
