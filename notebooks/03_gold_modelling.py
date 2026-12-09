# Databricks notebook source

# Gold pipeline logging function

from datetime import datetime, timezone

def write_gold_log(
    run_id,
    start_time,
    source_count,
    inserted_count,
    updated_count,
    unchanged_count,
    status,
    error_message=None
):
    end_time = datetime.now(timezone.utc)

    log_data = [(
        str(run_id),
        "GOLD",
        start_time,
        end_time,
        int(source_count),
        int(inserted_count),
        int(updated_count),
        int(unchanged_count),
        0,
        str(status),
        error_message
    )]

    log_schema = """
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
    """

    log_df = spark.createDataFrame(
        log_data,
        schema=log_schema
    )

    log_df.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(LOG_TABLE)

    print(f"Gold execution log saved: {status}")


print("Gold logging function defined successfully")


# COMMAND ----------


import uuid

from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable

SILVER_TABLE = "workspace.silver.products_clean"

DIM_PRODUCT = "workspace.gold.dim_product"
DIM_CATEGORY = "workspace.gold.dim_category"
DIM_BRAND = "workspace.gold.dim_brand"

FACT_TABLE = "workspace.gold.fact_products"

LOG_TABLE = "workspace.monitoring.pipeline_run_logs"

print("Gold pipeline configuration completed")


# COMMAND ----------


def build_dimensions(silver_df):

    # Product dimension
    product_df = (
        silver_df.select(
            "product_id",
            "product_name",
            "description",
            "sku"
        )
        .withColumn(
            "record_hash",
            F.sha2(
                F.to_json(
                    F.struct(
                        "product_name",
                        "description",
                        "sku"
                    )
                ),
                256
            )
        )
        .withColumn(
            "updated_at",
            F.current_timestamp()
        )
    )

    # Category dimension
    category_df = (
        silver_df.select(
            F.col("category").alias("category_name")
        )
        .distinct()
        .withColumn(
            "category_key",
            F.sha2("category_name", 256)
        )
        .withColumn(
            "updated_at",
            F.current_timestamp()
        )
    )

    # Brand dimension
    brand_df = (
        silver_df.select(
            F.col("brand").alias("brand_name")
        )
        .distinct()
        .withColumn(
            "brand_key",
            F.sha2("brand_name", 256)
        )
        .withColumn(
            "updated_at",
            F.current_timestamp()
        )
    )

    return product_df, category_df, brand_df


print("Dimension building function is ready")


# COMMAND ----------


def build_fact_table(silver_df):

    fact_df = (
        silver_df

        .withColumn(
            "category_key",
            F.sha2("category", 256)
        )

        .withColumn(
            "brand_key",
            F.sha2("brand", 256)
        )

        .withColumn(
            "discounted_price",
            F.round(
                F.col("price") *
                (
                    1 - F.col("discount_percentage") / 100
                ),
                2
            ).cast("decimal(18,2)")
        )

        .withColumn(
            "inventory_value",
            (
                F.col("price") * F.col("stock")
            ).cast("decimal(28,2)")
        )

        .select(
            "product_id",
            "category_key",
            "brand_key",
            "price",
            "discount_percentage",
            "discounted_price",
            "rating",
            "stock",
            "inventory_value",
            "availability_status",
            "record_hash"
        )

        .withColumn(
            "updated_at",
            F.current_timestamp()
        )
    )

    return fact_df


print("Fact table building function is ready")


# COMMAND ----------


def merge_gold_table(
    source_df,
    table_name,
    key_column,
    hash_column=None,
    remove_missing=False
):

    target_df = spark.table(table_name)

    target_columns = [key_column]

    if hash_column:
        target_columns.append(hash_column)

    comparison = (
        source_df.alias("s")
        .join(
            target_df.select(*target_columns).alias("t"),
            F.col(f"s.{key_column}") ==
            F.col(f"t.{key_column}"),
            "left"
        )
    )

    change_type = F.when(
        F.col(f"t.{key_column}").isNull(),
        "NEW"
    )

    if hash_column:
        change_type = change_type.when(
            ~F.col(f"s.{hash_column}").eqNullSafe(
                F.col(f"t.{hash_column}")
            ),
            "UPDATED"
        )

    comparison = comparison.select(
        change_type.otherwise(
            "UNCHANGED"
        ).alias("change_type")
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

    deleted = 0

    if remove_missing:
        deleted = (
            target_df.select(key_column)
            .join(
                source_df.select(key_column),
                key_column,
                "left_anti"
            )
            .count()
        )

    if inserted + updated + deleted > 0:

        target = DeltaTable.forName(
            spark,
            table_name
        )

        merge = target.alias("t").merge(
            source_df.alias("s"),
            f"t.{key_column} = s.{key_column}"
        )

        if hash_column:
            merge = merge.whenMatchedUpdateAll(
                condition=(
                    f"NOT (t.{hash_column} "
                    f"<=> s.{hash_column})"
                )
            )

        merge = merge.whenNotMatchedInsertAll()

        if remove_missing:
            merge = merge.whenNotMatchedBySourceDelete()

        merge.execute()

    print(
        f"{table_name} | "
        f"Inserted: {inserted} | "
        f"Updated: {updated} | "
        f"Unchanged: {unchanged} | "
        f"Deleted: {deleted}"
    )

    return inserted, updated, unchanged, deleted

print("Gold incremental loading function is ready")

# COMMAND ----------


def validate_gold_tables(expected_count):

    fact_df = spark.table(FACT_TABLE)

    fact_count = fact_df.count()

    unique_count = (
        fact_df.select("product_id")
        .distinct()
        .count()
    )

    if fact_count != expected_count:
        raise ValueError(
            "Gold and Silver row counts do not match"
        )

    if fact_count != unique_count:
        raise ValueError(
            "Duplicate products found in fact table"
        )

    relationships = [
        (DIM_PRODUCT, "product_id"),
        (DIM_CATEGORY, "category_key"),
        (DIM_BRAND, "brand_key")
    ]

    for table_name, key in relationships:

        dimension_df = spark.table(table_name)

        duplicate_keys = (
            dimension_df.groupBy(key)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        if duplicate_keys > 0:
            raise ValueError(
                f"Duplicate keys in {table_name}"
            )

        orphan_count = (
            fact_df.join(
                dimension_df.select(key),
                key,
                "left_anti"
            )
            .count()
        )

        if orphan_count > 0:
            raise ValueError(
                f"Missing dimension references: {table_name}"
            )

    print("Fact records:", fact_count)
    print("Unique products:", unique_count)
    print("All Gold data quality checks passed")


print("Gold validation function is ready")


# COMMAND ----------


run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

source_count = 0
inserted = 0
updated = 0
unchanged = 0
deleted = 0

print("=" * 50)
print("GOLD PIPELINE STARTED")
print("Run ID:", run_id)
print("=" * 50)

try:

    # Step 1: Read cleaned Silver data
    silver_df = spark.table(SILVER_TABLE)

    source_count = silver_df.count()

    print("Silver records:", source_count)

    # Step 2: Build dimensions
    product_df, category_df, brand_df = (
        build_dimensions(silver_df)
    )

    # Step 3: Load product dimension
    merge_gold_table(
        product_df,
        DIM_PRODUCT,
        "product_id",
        "record_hash"
    )

    # Step 4: Load category dimension
    merge_gold_table(
        category_df,
        DIM_CATEGORY,
        "category_key"
    )

    # Step 5: Load brand dimension
    merge_gold_table(
        brand_df,
        DIM_BRAND,
        "brand_key"
    )

    # Step 6: Build fact table
    fact_df = build_fact_table(silver_df)

    # Step 7: Load fact table
    inserted, updated, unchanged, deleted = (
        merge_gold_table(
            fact_df,
            FACT_TABLE,
            "product_id",
            "record_hash",
            remove_missing=True
        )
    )

    # Step 8: Remove invalid or inactive products
    # from the current product dimension
    merge_gold_table(
        product_df,
        DIM_PRODUCT,
        "product_id",
        "record_hash",
        remove_missing=True
    )

    # Step 9: Validate Gold tables
    validate_gold_tables(source_count)

    # Step 10: Log success
    write_gold_log(
        run_id,
        start_time,
        source_count,
        inserted,
        updated,
        unchanged,
        "SUCCESS"
    )

    print("=" * 50)
    print("GOLD PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 50)

except Exception as e:

    print("Gold pipeline failed:", str(e))

    write_gold_log(
        run_id,
        start_time,
        source_count,
        inserted,
        updated,
        unchanged,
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
            sku
        FROM workspace.gold.dim_product
        ORDER BY product_id
        LIMIT 10
    """)
)

# COMMAND ----------


display(
    spark.sql("""
        SELECT
            category_key,
            category_name
        FROM workspace.gold.dim_category
        ORDER BY category_name
    """)
)

# COMMAND ----------


display(
    spark.sql("""
        SELECT
            brand_key,
            brand_name
        FROM workspace.gold.dim_brand
        ORDER BY brand_name
    """)
)

# COMMAND ----------


display(
    spark.sql("""
        SELECT
            product_id,
            price,
            discount_percentage,
            discounted_price,
            rating,
            stock,
            inventory_value
        FROM workspace.gold.fact_products
        ORDER BY product_id
        LIMIT 10
    """)
)

# COMMAND ----------


display(
    spark.sql("""
        SELECT
            p.product_id,
            p.product_name,
            c.category_name,
            b.brand_name,
            f.price,
            f.discounted_price,
            f.rating,
            f.stock,
            f.inventory_value

        FROM workspace.gold.fact_products f

        INNER JOIN workspace.gold.dim_product p
            ON f.product_id = p.product_id

        INNER JOIN workspace.gold.dim_category c
            ON f.category_key = c.category_key

        INNER JOIN workspace.gold.dim_brand b
            ON f.brand_key = b.brand_key

        ORDER BY p.product_id
        LIMIT 10
    """)
)

# COMMAND ----------


display(
    spark.sql("""
        SELECT 'Bronze' AS table_name,
            COUNT(*) AS total_records
        FROM workspace.bronze.products_raw

        UNION ALL

        SELECT 'Silver', COUNT(*)
        FROM workspace.silver.products_clean

        UNION ALL

        SELECT 'Dim Product', COUNT(*)
        FROM workspace.gold.dim_product

        UNION ALL

        SELECT 'Dim Category', COUNT(*)
        FROM workspace.gold.dim_category

        UNION ALL

        SELECT 'Dim Brand', COUNT(*)
        FROM workspace.gold.dim_brand

        UNION ALL

        SELECT 'Fact Products', COUNT(*)
        FROM workspace.gold.fact_products
    """)
)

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

display(
    spark.sql("""
        DESCRIBE TABLE workspace.monitoring.pipeline_run_logs
    """)
)

# COMMAND ----------

