# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, round

SOURCE_PATH = "/Volumes/workspace/default/my_volume_etl/raw_sales/"

# 1. BRONZE: Incremental ingestion via Auto Loader (cloudFiles)
@dp.table(comment="Raw sales files incrementally ingested via Auto Loader")
def sales_bronze_auto():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(SOURCE_PATH)
    )

# 2. SILVER: Enforce data quality expectations and deduplicate
@dp.materialized_view(comment="Valid, deduplicated sales orders")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("positive_amount", "sales_amount > 0")
def sales_silver_auto():
    return (
        spark.read.table("sales_bronze_auto")
        .dropDuplicates(["order_id"])
    )

# 3. GOLD: Business-level regional aggregation
@dp.materialized_view(comment="Total revenue aggregated by region")
def sales_gold_auto():
    return (
        spark.read.table("sales_silver_auto")
        .groupBy("region")
        .agg(round(sum("sales_amount"), 2).alias("total_sales"))
    )
