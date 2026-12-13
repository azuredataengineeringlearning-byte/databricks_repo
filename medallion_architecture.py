# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Create Volume and write sample CSV data
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.my_volume1")

csv_data = """order_id,order_date,region,product,sales_amount
1001,2026-12-01,North,Laptop,1200.50
1002,2026-12-01,South,Monitor,350.00
1003,2026-12-02,East,Keyboard,75.25
1003,2026-12-02,East,Keyboard,75.25
1004,2026-12-03,West,Mouse,-25.00
,2026-12-03,North,Headset,150.00
1005,2026-12-04,South,Laptop,1150.00
1006,2026-12-04,West,Monitor,0.00
1007,2026-12-05,East,Webcam,89.99
1008,2026-12-05,North,Monitor,320.00"""

file_path = "/Volumes/workspace/default/my_volume1/raw_sales.csv"
dbutils.fs.put(file_path, csv_data, overwrite=True)

# Verify the file exists
display(dbutils.fs.ls("/Volumes/workspace/default/my_volume1/"))

# COMMAND ----------

# MAGIC %md
# MAGIC #### 2. Run the ETL Pipeline (Extract, Transform, Load)

# COMMAND ----------

from pyspark.sql.functions import col, sum, round

# 1. EXTRACT (Bronze): Read raw CSV
df_bronze = (spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("/Volumes/workspace/default/my_volume1/raw_sales.csv")
)

# 2. TRANSFORM (Silver): Filter bad records and deduplicate
df_silver = (df_bronze
    .filter(col("order_id").isNotNull() & (col("sales_amount") > 0))
    .dropDuplicates(["order_id"])
)

# 3. TRANSFORM (Gold): Aggregate sales by region
df_gold = (df_silver
    .groupBy("region")
    .agg(round(sum("sales_amount"), 2).alias("total_sales"))
)

# 4. LOAD: Save as Delta tables in Unity Catalog
df_silver.write.format("delta").mode("overwrite").saveAsTable("workspace.default.sales_silver")
df_gold.write.format("delta").mode("overwrite").saveAsTable("workspace.default.sales_gold")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.default.sales_gold

# COMMAND ----------

# MAGIC %md
# MAGIC #### Clean up
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --DROP TABLE IF EXISTS workspace.default.sales_silver;
# MAGIC --DROP TABLE IF EXISTS workspace.default.sales_gold;
# MAGIC --DROP VOLUME IF EXISTS workspace.default.my_volume1;