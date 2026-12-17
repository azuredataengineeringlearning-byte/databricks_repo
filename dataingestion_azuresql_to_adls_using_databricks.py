# Databricks notebook source
# MAGIC %md
# MAGIC #### 1. Ingest data from Azure SQL DB to ADLS Gen2

# COMMAND ----------

server = "freesqldbserver1209.database.windows.net"
database = "free-sql-db-8938434"
port = 1433

username = "sqladmin"
password =<>

jdbc_url = (
    f"jdbc:sqlserver://{server}:{port};"
    f"databaseName={database};"
    "encrypt=true;"
    "trustServerCertificate=false;"
    "loginTimeout=30;"
)

connection_properties = {
    "user": username,
    "password": password,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

customers_df = spark.read.jdbc(
    url=jdbc_url,
    table="dbo.Customers",
    properties=connection_properties
)

display(customers_df)

# COMMAND ----------


orders_df = spark.read.jdbc(
    url=jdbc_url,
    table="dbo.Orders",
    properties=connection_properties
)

display(orders_df)

# COMMAND ----------

spark.conf.set(
    "fs.azure.account.key.storageaccountdec09.dfs.core.windows.net","")


# COMMAND ----------

customers_df.write.mode("overwrite").format("csv").option("header", True).option("inferSchema", True).save("abfss://input@storageaccountdec09.dfs.core.windows.net/csv/customers")


orders_df.write.mode("overwrite").format("csv").option("header", True).option("inferSchema", True).save("abfss://input@storageaccountdec09.dfs.core.windows.net/csv/orders")

# COMMAND ----------

customer_df1 = spark.read.option('header', True).option('inferSchema', True).csv("abfss://input@storageaccountdec09.dfs.core.windows.net/csv/customers")
order_df1 = spark.read.option('header', True).option('inferSchema', True).csv("abfss://input@storageaccountdec09.dfs.core.windows.net/csv/orders")

# COMMAND ----------

# DBTITLE 1,Clean and join customers and orders
from pyspark.sql import functions as F

# --- Customers: clean text fields, handle nulls, dedupe ---
customers_clean = (
    customer_df1
    .withColumn("CustomerID", F.col("CustomerID").cast("int"))
    .withColumn("CustomerName", F.initcap(F.trim(F.col("CustomerName"))))
    .withColumn("Email", F.lower(F.trim(F.col("Email"))))
    .withColumn("City", F.coalesce(F.initcap(F.trim(F.col("City"))), F.lit("Unknown")))
    .withColumn("State", F.initcap(F.trim(F.col("State"))))
    .withColumn("Country", F.initcap(F.trim(F.col("Country"))))
    .withColumn("CreatedDate", F.to_date(F.col("CreatedDate")))
    .withColumn("HasEmail", F.col("Email").isNotNull())
    .dropDuplicates(["CustomerID"])
)

# --- Orders: standardize status, fill missing discount, compute amounts ---
orders_clean = (
    order_df1
    .withColumn("OrderID", F.col("OrderID").cast("int"))
    .withColumn("CustomerID", F.col("CustomerID").cast("int"))
    .withColumn("OrderDate", F.to_date(F.col("OrderDate")))
    .withColumn("ProductName", F.initcap(F.trim(F.col("ProductName"))))
    .withColumn("Quantity", F.col("Quantity").cast("int"))
    .withColumn("UnitPrice", F.col("UnitPrice").cast("decimal(12,2)"))
    .withColumn("Discount", F.coalesce(F.col("Discount").cast("decimal(5,2)"), F.lit(0).cast("decimal(5,2)")))
    .withColumn("OrderStatus", F.initcap(F.trim(F.col("OrderStatus"))))
    .dropDuplicates(["OrderID"])
    .withColumn("GrossAmount", (F.col("Quantity") * F.col("UnitPrice")).cast("decimal(14,2)"))
    .withColumn("DiscountAmount", F.round(F.col("GrossAmount") * F.col("Discount") / 100, 2).cast("decimal(14,2)"))
    .withColumn("NetAmount", (F.col("GrossAmount") - F.col("DiscountAmount")).cast("decimal(14,2)"))
    .withColumn("OrderYear", F.year("OrderDate"))
    .withColumn("OrderMonth", F.month("OrderDate"))
)

# --- Join orders with customer attributes ---
final_df = (
    orders_clean.alias("o")
    .join(customers_clean.alias("c"), on="CustomerID", how="left")
    .select(
        "OrderID", "OrderDate", "OrderYear", "OrderMonth",
        "CustomerID", "CustomerName", "Email", "HasEmail", "City", "State", "Country",
        "ProductName", "Quantity", "UnitPrice", "Discount",
        "GrossAmount", "DiscountAmount", "NetAmount", "OrderStatus",
    )
    .withColumn("LoadTimestamp", F.current_timestamp())
)

display(final_df)

# COMMAND ----------

# DBTITLE 1,Write final output
output_path = "abfss://input@storageaccountdec09.dfs.core.windows.net/output/customer_orders"

(
    final_df.write
    .mode("overwrite")
    .format("delta") # columnar formats cid = [1,2,3,3,4,........]#cname=...... country[....]  delta = parquet + additional capabilities
    .option("overwriteSchema", True)
    .partitionBy("OrderYear", "OrderMonth")
    .save(output_path)
)

# Verify the write
written_df = spark.read.format("delta").load(output_path)
print(f"Rows written: {written_df.count()}")
display(written_df.groupBy("OrderYear", "OrderMonth", "OrderStatus").agg(F.count("*").alias("orders"), F.sum("NetAmount").alias("net_amount")).orderBy("OrderYear", "OrderMonth", "OrderStatus"))
