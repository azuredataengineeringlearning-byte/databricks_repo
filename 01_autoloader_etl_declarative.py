# Databricks notebook source
# 1. Create Volume and landing folder in the 'workspace' catalog
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.my_volume_etl")
dbutils.fs.mkdirs("/Volumes/workspace/default/my_volume_etl/raw_sales")

# 2. Write Batch 1 CSV into the folder
batch1_csv = """order_id,order_date,region,product,sales_amount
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

dbutils.fs.put("/Volumes/workspace/default/my_volume_etl/raw_sales/batch1.csv", batch1_csv, overwrite=True)

# Verify file placement
display(dbutils.fs.ls("/Volumes/workspace/default/my_volume_etl/raw_sales/"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from workspace.default.sales_gold_auto

# COMMAND ----------

# MAGIC %md
# MAGIC #### Batch2 

# COMMAND ----------

batch2_csv = """order_id,order_date,region,product,sales_amount
1009,2026-12-06,West,Laptop,999.00
1010,2026-12-06,North,Docking Station,200.00"""

dbutils.fs.put("/Volumes/workspace/default/my_volume_etl/raw_sales/batch2.csv", batch2_csv, overwrite=True)


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from workspace.default.sales_gold_auto