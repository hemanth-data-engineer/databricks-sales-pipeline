"""Imperative Notebook version of the sales pipeline.

Run this code in a Databricks Python Notebook on Serverless compute.
The final production-style version is lakeflow_pipeline.py.
"""

from pyspark.sql.functions import avg, col, count, month, round, sum, year


# 1. Auto Loader: load only new CSV files into Bronze.
source_folder = "/Volumes/workspace/bronze/landing_files"
checkpoint_folder = "/Volumes/workspace/bronze/checkpoints/sales_autoloader"
bronze_table = "workspace.bronze.sales_autoloader"

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", checkpoint_folder)
    .option("cloudFiles.inferColumnTypes", True)
    .option("header", True)
    .load(source_folder)
    .writeStream.option("checkpointLocation", checkpoint_folder)
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
query.awaitTermination()

# 2. Silver: deduplicate, fill missing regions, and enrich the data.
bronze_df = spark.table(bronze_table)
silver_df = (
    bronze_df.dropDuplicates(["order_id"])
    .fillna({"region": "Unknown"})
    .withColumn("revenue", col("quantity") * col("price"))
    .withColumn("order_year", year(col("order_date")))
    .withColumn("order_month", month(col("order_date")))
)
silver_df.write.mode("overwrite").saveAsTable("workspace.silver.sales_clean")

# 3. Gold: create the category-wise revenue summary.
gold_df = (
    silver_df.groupBy("category")
    .agg(
        count("*").alias("total_orders"),
        sum("quantity").alias("total_quantity"),
        sum("revenue").alias("total_revenue"),
        round(avg("revenue"), 2).alias("avg_revenue"),
    )
    .orderBy("total_revenue", ascending=False)
)
gold_df.write.mode("overwrite").saveAsTable(
    "workspace.gold.sales_category_summary"
)

print("Sales pipeline completed successfully")
print("Bronze rows:", spark.table(bronze_table).count())
print("Silver rows:", spark.table("workspace.silver.sales_clean").count())
display(gold_df)
