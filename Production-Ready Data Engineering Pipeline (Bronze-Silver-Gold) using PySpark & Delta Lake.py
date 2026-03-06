# Databricks notebook source
# =====================================================
# SETUP
# =====================================================

from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Create Schemas (run once)
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

# =====================================================
# BRONZE LAYER - RAW INGESTION (APPEND ONLY)
# =====================================================

# Customers
customers_data = [
    (1, "Vishal", "Bangalore"),
    (2, "Arun", "Chennai"),
    (3, "Meena", "Hyderabad")
]

customers_df = spark.createDataFrame(
    customers_data,
    ["customer_id", "name", "city"]
)

customers_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("workspace.bronze.customers")


# Products
products_data = [
    (101, "Laptop", "Electronics", 60000),
    (102, "Phone", "Electronics", 25000),
    (103, "Shoes", "Fashion", 3000)
]

products_df = spark.createDataFrame(
    products_data,
    ["product_id", "product_name", "category", "price"]
)

products_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("workspace.bronze.products")


# Orders
orders_data = [
    (1001, 1, "2025-02-01", 101, 1),
    (1001, 1, "2025-02-01", 103, 2),
    (1002, 2, "2025-02-02", 102, 1),
    (1003, 1, "2025-02-05", 102, 1),
    (1004, 3, "2025-02-06", 103, 3)
]

orders_df = spark.createDataFrame(
    orders_data,
    ["order_id", "customer_id", "order_date", "product_id", "quantity"]
)

orders_df.write.format("delta") \
    .mode("append") \
    .saveAsTable("workspace.bronze.orders")


# =====================================================
# SILVER LAYER - CLEANING & ENRICHMENT
# =====================================================

orders_df = spark.table("workspace.bronze.orders")
products_df = spark.table("workspace.bronze.products")
customers_df = spark.table("workspace.bronze.customers")

# Convert to Date
orders_df = orders_df.withColumn("order_date", to_date("order_date"))

# Join
orders_enriched = orders_df \
    .join(products_df, "product_id", "left") \
    .join(customers_df, "customer_id", "left")

# Calculate total
orders_enriched = orders_enriched.withColumn(
    "total_amount",
    col("price") * col("quantity")
)

# Data Quality Filter
orders_valid = orders_enriched.filter(
    col("order_id").isNotNull() &
    col("customer_id").isNotNull() &
    col("product_id").isNotNull() &
    col("total_amount").isNotNull() &
    (col("total_amount") > 0)
)

# Deduplication
window_spec = Window.partitionBy("order_id", "product_id") \
                    .orderBy(col("order_date").desc())

orders_dedup = orders_valid.withColumn(
    "rn", row_number().over(window_spec)
).filter(col("rn") == 1).drop("rn")

# Add audit column
orders_final = orders_dedup.withColumn(
    "updated_at", current_timestamp()
)

# Overwrite Silver (allowed)
orders_final.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("workspace.silver.orders_cleaned")


# =====================================================
# GOLD LAYER - FACT TABLE (INCREMENTAL MERGE)
# =====================================================

silver_df = spark.table("workspace.silver.orders_cleaned")

# CAST TO MATCH GOLD EXACTLY
source_df = silver_df.select(
    col("order_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("order_date").cast("date"),
    col("quantity").cast("int"),
    col("price").cast("double"),
    col("total_amount").cast("double"),
    col("updated_at").cast("timestamp")
)

# Create table if not exists
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.gold.fact_orders (
    order_id INT,
    customer_id INT,
    product_id INT,
    order_date DATE,
    quantity INT,
    price DOUBLE,
    total_amount DOUBLE,
    updated_at TIMESTAMP
)
USING DELTA
PARTITIONED BY (order_date)
""")

fact_table = DeltaTable.forName(spark, "workspace.gold.fact_orders")

fact_table.alias("target").merge(
    source_df.alias("source"),
    "target.order_id = source.order_id AND target.product_id = source.product_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()


# =====================================================
# GOLD DIMENSIONS (SCD TYPE 1)
# =====================================================

# DIM CUSTOMERS
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.gold.dim_customers (
    customer_id INT,
    name STRING,
    city STRING,
    updated_at TIMESTAMP
)
USING DELTA
""")

dim_customers = DeltaTable.forName(spark, "workspace.gold.dim_customers")

customer_source = silver_df.select(
    col("customer_id").cast("int"),
    col("name"),
    col("city"),
    col("updated_at").cast("timestamp")
).distinct()

dim_customers.alias("target").merge(
    customer_source.alias("source"),
    "target.customer_id = source.customer_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()


# DIM PRODUCTS
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.gold.dim_products (
    product_id INT,
    product_name STRING,
    category STRING,
    price DOUBLE,
    updated_at TIMESTAMP
)
USING DELTA
""")

dim_products = DeltaTable.forName(spark, "workspace.gold.dim_products")

product_source = silver_df.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double"),
    col("updated_at").cast("timestamp")
).distinct()

dim_products.alias("target").merge(
    product_source.alias("source"),
    "target.product_id = source.product_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()


# =====================================================
# BUSINESS AGGREGATIONS
# =====================================================

silver_df.groupBy("order_date") \
    .agg(sum("total_amount").alias("daily_revenue")) \
    .write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.gold.daily_revenue")

silver_df.groupBy("product_name") \
    .agg(sum("total_amount").alias("total_revenue")) \
    .write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.gold.top_products")

silver_df.groupBy("customer_id") \
    .agg(countDistinct("order_id").alias("order_count")) \
    .filter("order_count > 1") \
    .write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.gold.repeat_customers")


# =====================================================
# OPTIMIZATION
# =====================================================

spark.sql("OPTIMIZE workspace.gold.fact_orders ZORDER BY (customer_id)")
spark.sql("VACUUM workspace.gold.fact_orders RETAIN 168 HOURS")
print("Fact count:", spark.table("workspace.gold.fact_orders").count())
print("Dim customers:", spark.table("workspace.gold.dim_customers").count())
print("Dim products:", spark.table("workspace.gold.dim_products").count())
print("Daily revenue:", spark.table("workspace.gold.daily_revenue").count())
spark.table("workspace.gold.fact_orders").printSchema()