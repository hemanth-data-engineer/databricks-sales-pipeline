"""Lakeflow Declarative Pipeline for the Databricks sales project.

Pipeline name: sales_lakeflow_pipeline
Destination: workspace.default
Source volume: /Volumes/workspace/bronze/landing_files
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import avg, col, count, month, round, sum, year
from pyspark.sql.types import (
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


sales_schema = StructType(
    [
        StructField("order_id", IntegerType(), True),
        StructField("order_date", DateType(), True),
        StructField("product", StringType(), True),
        StructField("category", StringType(), True),
        StructField("region", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("price", IntegerType(), True),
    ]
)


@dp.table(
    name="sales_bronze_lakeflow",
    comment="Raw sales data loaded from CSV files using Auto Loader",
)
def sales_bronze_lakeflow():
    """Load new CSV files incrementally into the Bronze streaming table."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .schema(sales_schema)
        .load("/Volumes/workspace/bronze/landing_files")
    )


@dp.materialized_view(
    name="sales_silver_lakeflow",
    comment="Cleaned and enriched sales data",
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_price", "price >= 0")
def sales_silver_lakeflow():
    """Clean Bronze data and add revenue and date dimensions."""
    return (
        spark.read.table("sales_bronze_lakeflow")
        .dropDuplicates(["order_id"])
        .fillna({"region": "Unknown"})
        .withColumn("revenue", col("quantity") * col("price"))
        .withColumn("order_year", year(col("order_date")))
        .withColumn("order_month", month(col("order_date")))
    )


@dp.materialized_view(
    name="sales_gold_lakeflow",
    comment="Category-wise sales summary for reporting",
)
def sales_gold_lakeflow():
    """Create the category-level Gold reporting dataset."""
    return (
        spark.read.table("sales_silver_lakeflow")
        .groupBy("category")
        .agg(
            count("*").alias("total_orders"),
            sum("quantity").alias("total_quantity"),
            sum("revenue").alias("total_revenue"),
            round(avg("revenue"), 2).alias("avg_revenue"),
        )
        .orderBy("total_revenue", ascending=False)
    )
