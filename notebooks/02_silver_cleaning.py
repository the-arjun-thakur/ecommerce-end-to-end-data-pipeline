# Databricks notebook source

import uuid

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

BRONZE_TABLE = "workspace.bronze.products_raw"

SILVER_TABLE = "workspace.silver.products_clean"

REJECTED_TABLE = "workspace.silver.rejected_records"

LOG_TABLE = "workspace.monitoring.pipeline_run_logs"

print("Silver pipeline configuration completed")


# COMMAND ----------


def clean_text(column_name):

    value = F.trim(F.col(column_name))

    return F.when(
        value.isNull() | (value == ""),
        F.lit(None).cast("string")
    ).otherwise(value)


print("Text cleaning function is ready")


# COMMAND ----------


def extract_product_fields(bronze_df):

    df = bronze_df.select(
        "record_key",
        "product_id",
        "raw_json",
        "record_hash",
        "ingested_at",

        F.get_json_object(
            "raw_json", "$.title"
        ).alias("product_name"),

        F.get_json_object(
            "raw_json", "$.description"
        ).alias("description"),

        F.get_json_object(
            "raw_json", "$.category"
        ).alias("category"),

        F.get_json_object(
            "raw_json", "$.brand"
        ).alias("brand"),

        F.get_json_object(
            "raw_json", "$.price"
        ).alias("price_raw"),

        F.get_json_object(
            "raw_json", "$.discountPercentage"
        ).alias("discount_raw"),

        F.get_json_object(
            "raw_json", "$.rating"
        ).alias("rating_raw"),

        F.get_json_object(
            "raw_json", "$.stock"
        ).alias("stock_raw"),

        F.get_json_object(
            "raw_json", "$.sku"
        ).alias("sku"),

        F.get_json_object(
            "raw_json", "$.availabilityStatus"
        ).alias("availability_status")
    )

    return df


print("JSON extraction function is ready")


# COMMAND ----------


def clean_product_data(df):

    # Remove unnecessary spaces
    text_columns = [
        "product_name",
        "description",
        "category",
        "brand",
        "sku",
        "availability_status"
    ]

    for column in text_columns:
        df = df.withColumn(
            column,
            clean_text(column)
        )

    # Standardize category values
    df = df.withColumn(
        "category",
        F.lower(F.col("category"))
    )

    # Handle optional missing values
    df = df.fillna({
        "brand": "Unknown",
        "description": "",
        "sku": "Unknown",
        "availability_status": "Unknown"
    })

    # Convert numeric data safely
    df = (
        df.withColumn(
            "price",
            F.expr(
                "try_cast(price_raw AS DECIMAL(18,2))"
            )
        )
        .withColumn(
            "discount_percentage",
            F.expr(
                "try_cast(discount_raw AS DOUBLE)"
            )
        )
        .withColumn(
            "rating",
            F.expr(
                "try_cast(rating_raw AS DOUBLE)"
            )
        )
        .withColumn(
            "stock",
            F.when(
                F.col("stock_raw").rlike(r"^[+-]?[0-9]+$"),
                F.expr(
                    "try_cast(stock_raw AS BIGINT)"
                )
            )
        )
    )

    return df


print("Data cleaning function is ready")


# COMMAND ----------


def validate_product_data(df):

    df = df.withColumn(
        "rejection_reason",

        F.concat_ws(
            "; ",

            F.when(
                F.col("product_id").isNull() |
                (F.col("product_id") <= 0),
                F.lit("Invalid product ID")
            ),

            F.when(
                F.col("product_name").isNull(),
                F.lit("Missing product name")
            ),

            F.when(
                F.col("category").isNull(),
                F.lit("Missing category")
            ),

            F.when(
                F.col("price").isNull() |
                (F.col("price") <= 0),
                F.lit("Invalid price")
            ),

            F.when(
                F.col("rating").isNull() |
                F.isnan("rating") |
                (F.col("rating") < 0) |
                (F.col("rating") > 5),
                F.lit("Invalid rating")
            ),

            F.when(
                F.col("stock").isNull() |
                (F.col("stock") < 0),
                F.lit("Invalid stock quantity")
            ),

            F.when(
                F.col("discount_percentage").isNull() |
                F.isnan("discount_percentage") |
                (F.col("discount_percentage") < 0) |
                (F.col("discount_percentage") > 100),
                F.lit("Invalid discount percentage")
            )
        )
    )

    valid_df = df.filter(
        F.col("rejection_reason") == ""
    )

    rejected_df = df.filter(
        F.col("rejection_reason") != ""
    )

    return valid_df, rejected_df


print("Data quality validation function is ready")


# COMMAND ----------


def load_silver_incrementally(valid_df, rejected_df):

    clean_df = valid_df.select(
        "product_id",
        "product_name",
        "description",
        "category",
        "brand",
        "price",
        "discount_percentage",
        "rating",
        "stock",
        "sku",
        "availability_status",
        "record_hash",
        "ingested_at"
    ).withColumn(
        "processed_at",
        F.current_timestamp()
    )

    target_df = spark.table(SILVER_TABLE).select(
        "product_id",
        "record_hash"
    )

    comparison = (
        clean_df.alias("s")
        .join(
            target_df.alias("t"),
            F.col("s.product_id") ==
            F.col("t.product_id"),
            "left"
        )
        .select(
            F.when(
                F.col("t.product_id").isNull(),
                "NEW"
            ).when(
                F.col("s.record_hash") !=
                F.col("t.record_hash"),
                "UPDATED"
            ).otherwise(
                "UNCHANGED"
            ).alias("change_type")
        )
    )

    counts = {
        row["change_type"]: row["count"]
        for row in comparison.groupBy(
            "change_type"
        ).count().collect()
    }

    inserted = counts.get("NEW", 0)
    updated = counts.get("UPDATED", 0)
    unchanged = counts.get("UNCHANGED", 0)

    target = DeltaTable.forName(
        spark,
        SILVER_TABLE
    )

    if inserted + updated > 0:

        (
            target.alias("t")
            .merge(
                clean_df.alias("s"),
                "t.product_id = s.product_id"
            )
            .whenMatchedUpdateAll(
                condition="t.record_hash <> s.record_hash"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    # Remove previously valid products that
    # have now become invalid

    invalid_ids = (
        rejected_df
        .select("product_id")
        .filter(F.col("product_id").isNotNull())
        .distinct()
    )

    if invalid_ids.count() > 0:

        (
            target.alias("t")
            .merge(
                invalid_ids.alias("s"),
                "t.product_id = s.product_id"
            )
            .whenMatchedDelete()
            .execute()
        )

    return inserted, updated, unchanged


print("Silver incremental loading function is ready")


# COMMAND ----------


def save_rejected_records(rejected_df, run_id):

    quarantine_df = (
        rejected_df.select(
            "record_key",
            "product_id",
            "raw_json",
            "record_hash",
            "rejection_reason"
        )
        .withColumn(
            "rejected_at",
            F.current_timestamp()
        )
        .withColumn(
            "run_id",
            F.lit(run_id)
        )
    )

    if quarantine_df.count() > 0:

        target = DeltaTable.forName(
            spark,
            REJECTED_TABLE
        )

        (
            target.alias("t")
            .merge(
                quarantine_df.alias("s"),
                """
                t.record_key = s.record_key
                AND t.record_hash = s.record_hash
                AND t.rejection_reason = s.rejection_reason
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )


def write_silver_log(
    run_id,
    start_time,
    source_count,
    inserted_count,
    updated_count,
    unchanged_count,
    rejected_count,
    status,
    error_message=None
):

    log_data = [(
        run_id,
        "SILVER",
        start_time,
        datetime.now(timezone.utc),
        source_count,
        inserted_count,
        updated_count,
        unchanged_count,
        rejected_count,
        status,
        error_message
    )]

    log_schema = """
        run_id STRING,
        stage STRING,
        start_time TIMESTAMP,
        end_time TIMESTAMP,
        source_count LONG,
        inserted_count LONG,
        updated_count LONG,
        unchanged_count LONG,
        rejected_count LONG,
        status STRING,
        error_message STRING
    """

    spark.createDataFrame(
        log_data,
        schema=log_schema
    ).write.mode("append").saveAsTable(
        LOG_TABLE
    )


print("Rejected records and monitoring functions are ready")


# COMMAND ----------


run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

source_count = 0
valid_count = 0
rejected_count = 0

inserted = 0
updated = 0
unchanged = 0

print("=" * 50)
print("SILVER PIPELINE STARTED")
print("Run ID:", run_id)
print("=" * 50)

try:

    # Step 1: Read Bronze table
    bronze_df = spark.table(BRONZE_TABLE)

    source_count = bronze_df.count()

    print("Bronze records:", source_count)

    if source_count == 0:
        raise ValueError("Bronze table is empty")

    # Step 2: Check Bronze uniqueness
    duplicate_keys = (
        bronze_df.groupBy("record_key")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_keys > 0:
        raise ValueError(
            "Duplicate record keys detected in Bronze"
        )

    # Step 3: Extract JSON fields
    extracted_df = extract_product_fields(
        bronze_df
    )

    # Step 4: Clean data
    cleaned_df = clean_product_data(
        extracted_df
    )

    # Step 5: Validate data
    valid_df, rejected_df = (
        validate_product_data(cleaned_df)
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    print("Valid records:", valid_count)
    print("Rejected records:", rejected_count)

    # Step 6: Check row reconciliation
    if source_count != valid_count + rejected_count:
        raise ValueError(
            "Data quality reconciliation failed"
        )

    # Step 7: Save rejected records
    save_rejected_records(
        rejected_df,
        run_id
    )

    # Step 8: Load clean records
    inserted, updated, unchanged = (
        load_silver_incrementally(
            valid_df,
            rejected_df
        )
    )

    print("New records:", inserted)
    print("Updated records:", updated)
    print("Unchanged records:", unchanged)

    # Step 9: Verify Silver uniqueness
    silver_df = spark.table(SILVER_TABLE)

    silver_count = silver_df.count()

    unique_count = (
        silver_df.select("product_id")
        .distinct()
        .count()
    )

    if silver_count != unique_count:
        raise ValueError(
            "Duplicate product IDs detected in Silver"
        )

    if silver_count != valid_count:
        raise ValueError(
            "Silver row count does not match valid records"
        )

    # Step 10: Log successful execution
    write_silver_log(
        run_id,
        start_time,
        source_count,
        inserted,
        updated,
        unchanged,
        rejected_count,
        "SUCCESS"
    )

    print("=" * 50)
    print("SILVER PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 50)

except Exception as e:

    print("Silver pipeline failed:", str(e))

    write_silver_log(
        run_id,
        start_time,
        source_count,
        inserted,
        updated,
        unchanged,
        rejected_count,
        "FAILED",
        str(e)
    )

    raise


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            product_id,
            product_name,
            category,
            brand,
            price,
            rating,
            stock
        FROM workspace.silver.products_clean
        ORDER BY product_id
        LIMIT 10
    """)
)


# COMMAND ----------


display(
    spark.sql("""
        DESCRIBE TABLE
        workspace.silver.products_clean
    """)
)


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            COUNT(*) AS total_records,

            COUNT(DISTINCT product_id)
                AS unique_products,

            COUNT(*) - COUNT(DISTINCT product_id)
                AS duplicate_records,

            COUNT_IF(product_name IS NULL)
                AS missing_names,

            COUNT_IF(price IS NULL OR price <= 0)
                AS invalid_prices,

            COUNT_IF(
                rating IS NULL
                OR isnan(rating)
                OR rating < 0
                OR rating > 5
            ) AS invalid_ratings,

            COUNT_IF(stock IS NULL OR stock < 0)
                AS invalid_stock

        FROM workspace.silver.products_clean
    """)
)


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            product_id,
            rejection_reason,
            rejected_at
        FROM workspace.silver.rejected_records
        ORDER BY rejected_at DESC
    """)
)


# COMMAND ----------


import json

test_products = [
    {
        "id": 9001,
        "title": "Valid Test Product",
        "category": "electronics",
        "price": 100,
        "rating": 4.5,
        "stock": 10,
        "discountPercentage": 5
    },
    {
        "id": 9002,
        "title": "Negative Price Product",
        "category": "electronics",
        "price": -50,
        "rating": 4,
        "stock": 10,
        "discountPercentage": 5
    },
    {
        "id": 9003,
        "title": "Invalid Rating Product",
        "category": "electronics",
        "price": 100,
        "rating": 8,
        "stock": 10,
        "discountPercentage": 5
    },
    {
        "id": 9004,
        "title": None,
        "category": "electronics",
        "price": 100,
        "rating": 4,
        "stock": 10,
        "discountPercentage": 5
    },
    {
        "id": 9005,
        "title": "Invalid Stock Product",
        "category": "electronics",
        "price": 100,
        "rating": 4,
        "stock": -10,
        "discountPercentage": 5
    },
    {
        "id": 9006,
        "title": "Wrong Data Type Product",
        "category": "electronics",
        "price": "abc",
        "rating": 4,
        "stock": 10,
        "discountPercentage": 5
    }
]

test_rows = [
    (
        f"id:{product['id']}",
        product["id"],
        json.dumps(product),
        "test_hash_" + str(product["id"]),
        datetime.now(timezone.utc)
    )
    for product in test_products
]

test_schema = """
    record_key STRING,
    product_id LONG,
    raw_json STRING,
    record_hash STRING,
    ingested_at TIMESTAMP
"""

test_df = spark.createDataFrame(
    test_rows,
    schema=test_schema
)

test_extracted = extract_product_fields(test_df)

test_cleaned = clean_product_data(test_extracted)

test_valid, test_rejected = (
    validate_product_data(test_cleaned)
)

print("Total test records:", test_df.count())
print("Valid test records:", test_valid.count())
print("Rejected test records:", test_rejected.count())

display(
    test_rejected.select(
        "product_id",
        "product_name",
        "rejection_reason"
    ).orderBy("product_id")
)

assert test_valid.count() == 1
assert test_rejected.count() == 5

print("All data quality tests passed!")


# COMMAND ----------

assert test_valid.count() == 1

# COMMAND ----------


display(
    spark.sql("""
        SELECT
            stage,
            source_count,
            inserted_count,
            updated_count,
            unchanged_count,
            rejected_count,
            status,
            start_time,
            end_time
        FROM workspace.monitoring.pipeline_run_logs
        ORDER BY start_time DESC
    """)
)


# COMMAND ----------

