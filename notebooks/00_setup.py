# Databricks notebook source

print("Hello, Databricks!")
print("E-Commerce Data Engineering Pipeline")
print("Project setup started successfully")


# COMMAND ----------


print("Spark Version:", spark.version)

data = [
    (1, "Laptop", 50000),
    (2, "Mobile", 20000),
    (3, "Headphones", 2000)
]

columns = ["product_id", "product_name", "price"]

df = spark.createDataFrame(data, columns)

display(df)


# COMMAND ----------


import requests

url = "https://dummyjson.com/products"

try:
    response = requests.get(
        url,
        params={"limit": 5, "skip": 0},
        timeout=30
    )

    response.raise_for_status()

    data = response.json()

    print("API connection successful")
    print("Status Code:", response.status_code)
    print("Total Products:", data["total"])
    print("Products Received:", len(data["products"]))

    for product in data["products"]:
        print(product["id"], product["title"])

except requests.exceptions.RequestException as e:
    print("API connection failed:", str(e))


# COMMAND ----------


display(spark.sql("SHOW CATALOGS"))


# COMMAND ----------


# Project configuration

CATALOG = "workspace"

schemas = [
    "bronze",
    "silver",
    "gold",
    "monitoring"
]

for schema in schemas:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}"
    )
    print(f"Schema created: {CATALOG}.{schema}")

print("All project schemas are ready!")


# COMMAND ----------


display(spark.sql("SHOW SCHEMAS IN workspace"))


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.monitoring.pipeline_run_logs (
    run_id STRING,
    stage STRING,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    source_count BIGINT,
    inserted_count BIGINT,
    updated_count BIGINT,
    unchanged_count BIGINT,
    rejected_count BIGINT,
    status STRING,
    error_message STRING
)
USING DELTA
""")

print("Pipeline monitoring table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.bronze.products_raw (
    record_key STRING NOT NULL,
    product_id BIGINT,
    raw_json STRING,
    record_hash STRING,
    ingested_at TIMESTAMP,
    run_id STRING,
    source_url STRING
)
USING DELTA
""")

print("Bronze raw products table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.silver.products_clean (
    product_id BIGINT NOT NULL,
    product_name STRING,
    description STRING,
    category STRING,
    brand STRING,
    price DECIMAL(18,2),
    discount_percentage DOUBLE,
    rating DOUBLE,
    stock BIGINT,
    sku STRING,
    availability_status STRING,
    record_hash STRING,
    ingested_at TIMESTAMP,
    processed_at TIMESTAMP
)
USING DELTA
""")

print("Silver clean products table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.silver.rejected_records (
    record_key STRING,
    product_id BIGINT,
    raw_json STRING,
    record_hash STRING,
    rejection_reason STRING,
    rejected_at TIMESTAMP,
    run_id STRING
)
USING DELTA
""")

print("Rejected records table created successfully")


# COMMAND ----------


display(
    spark.sql("SHOW TABLES IN workspace.silver")
)


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.gold.dim_product (
    product_id BIGINT NOT NULL,
    product_name STRING,
    description STRING,
    sku STRING,
    record_hash STRING,
    updated_at TIMESTAMP
)
USING DELTA
""")

print("Product dimension table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.gold.dim_category (
    category_key STRING NOT NULL,
    category_name STRING,
    updated_at TIMESTAMP
)
USING DELTA
""")

print("Category dimension table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.gold.dim_brand (
    brand_key STRING NOT NULL,
    brand_name STRING,
    updated_at TIMESTAMP
)
USING DELTA
""")

print("Brand dimension table created successfully")


# COMMAND ----------


spark.sql("""
CREATE TABLE IF NOT EXISTS
workspace.gold.fact_products (
    product_id BIGINT NOT NULL,
    category_key STRING,
    brand_key STRING,
    price DECIMAL(18,2),
    discount_percentage DOUBLE,
    discounted_price DECIMAL(18,2),
    rating DOUBLE,
    stock BIGINT,
    inventory_value DECIMAL(28,2),
    availability_status STRING,
    record_hash STRING,
    updated_at TIMESTAMP
)
USING DELTA
""")

print("Product fact table created successfully")


# COMMAND ----------


display(
    spark.sql("SHOW TABLES IN workspace.gold")
)


# COMMAND ----------

