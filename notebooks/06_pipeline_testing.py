# Databricks notebook source

# =====================================================
# E-COMMERCE DATA PIPELINE
# PHASE 9 - PIPELINE TESTING AND DATA QUALITY
# =====================================================

import uuid

from datetime import datetime, timezone
from pyspark.sql import functions as F

# Table configuration

BRONZE_TABLE = "workspace.bronze.products_raw"
SILVER_TABLE = "workspace.silver.products_clean"

DIM_PRODUCT = "workspace.gold.dim_product"
DIM_CATEGORY = "workspace.gold.dim_category"
DIM_BRAND = "workspace.gold.dim_brand"

FACT_TABLE = "workspace.gold.fact_products"

LOG_TABLE = "workspace.monitoring.pipeline_run_logs"

# Testing session configuration

TEST_RUN_ID = str(uuid.uuid4())
TEST_START_TIME = datetime.now(timezone.utc)

TEST_RESULTS = {}

# Reusable function to record test results

def record_test(test_name, passed, details):

    status = "PASS" if passed else "FAIL"

    TEST_RESULTS[test_name] = (
        test_name,
        status,
        str(details)
    )

    print(f"[{status}] {test_name}")
    print(f"Details: {details}")
    print("-" * 60)


print("=" * 60)
print("PIPELINE TESTING FRAMEWORK INITIALIZED")
print("=" * 60)

print("Test Run ID:", TEST_RUN_ID)
print("Start Time:", TEST_START_TIME)
print("Bronze Table:", BRONZE_TABLE)
print("Silver Table:", SILVER_TABLE)
print("Gold Fact Table:", FACT_TABLE)
print("Monitoring Table:", LOG_TABLE)

print("=" * 60)
print("Configuration completed successfully")


# COMMAND ----------


# TEST 1 - TABLE EXISTENCE

print("=" * 60)
print("TEST 1: TABLE EXISTENCE")
print("=" * 60)

required_tables = [
    BRONZE_TABLE,
    SILVER_TABLE,
    DIM_PRODUCT,
    DIM_CATEGORY,
    DIM_BRAND,
    FACT_TABLE,
    LOG_TABLE
]

table_results = []

for table_name in required_tables:

    exists = spark.catalog.tableExists(table_name)

    table_results.append((
        table_name,
        "EXISTS" if exists else "MISSING",
        "PASS" if exists else "FAIL"
    ))

    record_test(
        f"Table existence: {table_name}",
        exists,
        f"Table exists: {exists}"
    )

display(
    spark.createDataFrame(
        table_results,
        ["table_name", "existence_status", "test_status"]
    )
)


# COMMAND ----------


# TEST 2 - RECORD COUNT VALIDATION

print("=" * 60)
print("TEST 2: RECORD COUNT VALIDATION")
print("=" * 60)

bronze_df = spark.table(BRONZE_TABLE)
silver_df = spark.table(SILVER_TABLE)

dim_product_df = spark.table(DIM_PRODUCT)
dim_category_df = spark.table(DIM_CATEGORY)
dim_brand_df = spark.table(DIM_BRAND)

fact_df = spark.table(FACT_TABLE)

bronze_count = bronze_df.count()
silver_count = silver_df.count()

product_count = dim_product_df.count()
category_count = dim_category_df.count()
brand_count = dim_brand_df.count()

fact_count = fact_df.count()

count_results = [
    ("Bronze", "products_raw", bronze_count),
    ("Silver", "products_clean", silver_count),
    ("Gold", "dim_product", product_count),
    ("Gold", "dim_category", category_count),
    ("Gold", "dim_brand", brand_count),
    ("Gold", "fact_products", fact_count)
]

display(
    spark.createDataFrame(
        count_results,
        ["layer", "table_name", "record_count"]
    )
)

record_test(
    "Bronze contains data",
    bronze_count > 0,
    f"Bronze records: {bronze_count}"
)

record_test(
    "Bronze to Silver record count",
    bronze_count == silver_count,
    f"Bronze: {bronze_count}, Silver: {silver_count}"
)

record_test(
    "Silver to Gold product count",
    silver_count == product_count,
    f"Silver: {silver_count}, Product: {product_count}"
)

record_test(
    "Silver to Gold fact count",
    silver_count == fact_count,
    f"Silver: {silver_count}, Fact: {fact_count}"
)

record_test(
    "Category and brand dimensions populated",
    category_count > 0 and brand_count > 0,
    f"Categories: {category_count}, Brands: {brand_count}"
)


# COMMAND ----------


# INSPECT TABLE SCHEMAS

print("=" * 60)
print("SILVER PRODUCTS SCHEMA")
print("=" * 60)

spark.table(SILVER_TABLE).printSchema()

print("=" * 60)
print("GOLD PRODUCT DIMENSION SCHEMA")
print("=" * 60)

spark.table(DIM_PRODUCT).printSchema()

print("=" * 60)
print("GOLD CATEGORY DIMENSION SCHEMA")
print("=" * 60)

spark.table(DIM_CATEGORY).printSchema()

print("=" * 60)
print("GOLD BRAND DIMENSION SCHEMA")
print("=" * 60)

spark.table(DIM_BRAND).printSchema()

print("=" * 60)
print("GOLD FACT TABLE SCHEMA")
print("=" * 60)

spark.table(FACT_TABLE).printSchema()


# COMMAND ----------


# TEST 3 - NULL VALUE TESTING

print("=" * 60)
print("TEST 3: NULL VALUE TESTING")
print("=" * 60)

silver_df = spark.table(SILVER_TABLE)

required_columns = [
    "product_id",
    "product_name",
    "category",
    "brand",
    "price",
    "discount_percentage",
    "rating",
    "stock",
    "record_hash",
    "ingested_at",
    "processed_at"
]

null_results = []

for column_name in required_columns:

    null_count = silver_df.filter(
        F.col(column_name).isNull()
    ).count()

    passed = null_count == 0

    null_results.append((
        column_name,
        null_count,
        "PASS" if passed else "FAIL"
    ))

    record_test(
        f"Null check: {column_name}",
        passed,
        f"Null records: {null_count}"
    )

display(
    spark.createDataFrame(
        null_results,
        ["column_name", "null_count", "test_status"]
    )
)


# COMMAND ----------


# TEST 4 - DUPLICATE RECORD TESTING

print("=" * 60)
print("TEST 4: DUPLICATE RECORD TESTING")
print("=" * 60)

silver_df = spark.table(SILVER_TABLE)

total_records = silver_df.count()

unique_products = silver_df.select(
    "product_id"
).distinct().count()

duplicate_records = total_records - unique_products

duplicate_groups = (
    silver_df
    .groupBy("product_id")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_group_count = duplicate_groups.count()

record_test(
    "Silver product ID uniqueness",
    duplicate_records == 0,
    f"Duplicate records: {duplicate_records}"
)

duplicate_results = [
    ("Total records", total_records),
    ("Unique product IDs", unique_products),
    ("Duplicate records", duplicate_records),
    ("Duplicate product groups", duplicate_group_count)
]

display(
    spark.createDataFrame(
        duplicate_results,
        ["metric", "value"]
    )
)

if duplicate_records > 0:

    print("Duplicate products detected")

    display(duplicate_groups)

else:

    print("PASS: No duplicate products found")


# COMMAND ----------


# TEST 5 - BUSINESS RULE VALIDATION

print("=" * 60)
print("TEST 5: BUSINESS RULE VALIDATION")
print("=" * 60)

silver_df = spark.table(SILVER_TABLE)

business_rules = [

    (
        "Valid product ID",
        F.col("product_id") > 0
    ),

    (
        "Non-empty product name",
        F.length(F.trim(F.col("product_name"))) > 0
    ),

    (
        "Non-empty category",
        F.length(F.trim(F.col("category"))) > 0
    ),

    (
        "Non-empty brand",
        F.length(F.trim(F.col("brand"))) > 0
    ),

    (
        "Non-negative price",
        F.col("price") >= 0
    ),

    (
        "Non-negative stock",
        F.col("stock") >= 0
    ),

    (
        "Rating between 0 and 5",
        F.col("rating").between(0, 5)
    ),

    (
        "Discount between 0 and 100",
        F.col("discount_percentage").between(0, 100)
    )

]

business_results = []

for rule_name, valid_condition in business_rules:

    invalid_count = silver_df.filter(
        ~F.coalesce(valid_condition, F.lit(False))
    ).count()

    passed = invalid_count == 0

    business_results.append((
        rule_name,
        invalid_count,
        "PASS" if passed else "FAIL"
    ))

    record_test(
        rule_name,
        passed,
        f"Invalid records: {invalid_count}"
    )

display(
    spark.createDataFrame(
        business_results,
        ["business_rule", "invalid_records", "test_status"]
    )
)


# COMMAND ----------


# DISPLAY GOLD TABLE SCHEMAS

schema_results = []

gold_tables = [
    DIM_PRODUCT,
    DIM_CATEGORY,
    DIM_BRAND,
    FACT_TABLE
]

for table_name in gold_tables:

    for field in spark.table(table_name).schema.fields:

        schema_results.append((
            table_name.split(".")[-1],
            field.name,
            field.dataType.simpleString(),
            field.nullable
        ))

display(
    spark.createDataFrame(
        schema_results,
        [
            "table_name",
            "column_name",
            "data_type",
            "nullable"
        ]
    )
)


# COMMAND ----------


# TEST 6 - SCHEMA VALIDATION

print("=" * 60)
print("TEST 6: SCHEMA VALIDATION")
print("=" * 60)

expected_schemas = {

    SILVER_TABLE: {
        "product_id": "bigint",
        "product_name": "string",
        "description": "string",
        "category": "string",
        "brand": "string",
        "price": "decimal(18,2)",
        "discount_percentage": "double",
        "rating": "double",
        "stock": "bigint",
        "sku": "string",
        "availability_status": "string",
        "record_hash": "string",
        "ingested_at": "timestamp",
        "processed_at": "timestamp"
    },

    DIM_PRODUCT: {
        "product_id": "bigint",
        "product_name": "string",
        "description": "string",
        "sku": "string",
        "record_hash": "string",
        "updated_at": "timestamp"
    },

    DIM_CATEGORY: {
        "category_key": "string",
        "category_name": "string",
        "updated_at": "timestamp"
    },

    DIM_BRAND: {
        "brand_key": "string",
        "brand_name": "string",
        "updated_at": "timestamp"
    },

    FACT_TABLE: {
        "product_id": "bigint",
        "category_key": "string",
        "brand_key": "string"
    }
}

schema_validation_results = []

for table_name, expected_columns in expected_schemas.items():

    actual_schema = {
        field.name: field.dataType.simpleString()
        for field in spark.table(table_name).schema.fields
    }

    for column_name, expected_type in expected_columns.items():

        actual_type = actual_schema.get(
            column_name,
            "MISSING"
        )

        passed = actual_type == expected_type

        schema_validation_results.append((
            table_name.split(".")[-1],
            column_name,
            expected_type,
            actual_type,
            "PASS" if passed else "FAIL"
        ))

        record_test(
            f"Schema: {table_name}.{column_name}",
            passed,
            f"Expected: {expected_type}, Actual: {actual_type}"
        )

schema_result_df = spark.createDataFrame(
    schema_validation_results,
    [
        "table_name",
        "column_name",
        "expected_type",
        "actual_type",
        "test_status"
    ]
)

display(schema_result_df)

print("=" * 60)

total_checks = len(schema_validation_results)

passed_checks = sum(
    row[4] == "PASS"
    for row in schema_validation_results
)

print("Total schema checks:", total_checks)
print("Passed:", passed_checks)
print("Failed:", total_checks - passed_checks)

print("=" * 60)


# COMMAND ----------


# TEST 7 - REFERENTIAL INTEGRITY

print("=" * 60)
print("TEST 7: REFERENTIAL INTEGRITY")
print("=" * 60)

fact_df = spark.table(FACT_TABLE)

relationships = [
    ("Product", DIM_PRODUCT, "product_id"),
    ("Category", DIM_CATEGORY, "category_key"),
    ("Brand", DIM_BRAND, "brand_key")
]

integrity_results = []

for dimension_name, dimension_table, key_column in relationships:

    dimension_df = spark.table(dimension_table)

    # Check dimension key uniqueness

    total_dimension_records = dimension_df.count()

    unique_dimension_keys = (
        dimension_df
        .select(key_column)
        .distinct()
        .count()
    )

    duplicate_keys = (
        total_dimension_records -
        unique_dimension_keys
    )

    null_dimension_keys = dimension_df.filter(
        F.col(key_column).isNull()
    ).count()

    # Find fact records without matching dimension

    orphan_records = (
        fact_df
        .join(
            dimension_df.select(key_column),
            on=key_column,
            how="left_anti"
        )
        .count()
    )

    passed = (
        duplicate_keys == 0
        and null_dimension_keys == 0
        and orphan_records == 0
    )

    integrity_results.append((
        dimension_name,
        key_column,
        duplicate_keys,
        null_dimension_keys,
        orphan_records,
        "PASS" if passed else "FAIL"
    ))

    record_test(
        f"{dimension_name} dimension key uniqueness",
        duplicate_keys == 0,
        f"Duplicate keys: {duplicate_keys}"
    )

    record_test(
        f"{dimension_name} dimension null keys",
        null_dimension_keys == 0,
        f"Null keys: {null_dimension_keys}"
    )

    record_test(
        f"Fact to {dimension_name} referential integrity",
        orphan_records == 0,
        f"Orphan records: {orphan_records}"
    )

display(
    spark.createDataFrame(
        integrity_results,
        [
            "dimension",
            "join_key",
            "duplicate_keys",
            "null_keys",
            "orphan_records",
            "test_status"
        ]
    )
)

# Check fact table product uniqueness

fact_count = fact_df.count()

unique_fact_products = (
    fact_df
    .select("product_id")
    .distinct()
    .count()
)

fact_duplicates = fact_count - unique_fact_products

record_test(
    "Gold fact product uniqueness",
    fact_duplicates == 0,
    f"Duplicate fact records: {fact_duplicates}"
)

print("Total fact records:", fact_count)
print("Unique fact products:", unique_fact_products)
print("Duplicate fact records:", fact_duplicates)


# COMMAND ----------


# INSPECT COMPLETE GOLD FACT TABLE SCHEMA

print("=" * 60)
print("GOLD FACT PRODUCTS SCHEMA")
print("=" * 60)

spark.table(FACT_TABLE).printSchema()


# COMMAND ----------

spark.table(FACT_TABLE).printSchema()

# COMMAND ----------


# COMPLETE GOLD FACT SCHEMA VALIDATION

expected_fact_columns = {
    "price": "decimal(18,2)",
    "discount_percentage": "double",
    "discounted_price": "decimal(18,2)",
    "rating": "double",
    "stock": "bigint",
    "inventory_value": "decimal(28,2)",
    "availability_status": "string",
    "record_hash": "string",
    "updated_at": "timestamp"
}

actual_fact_schema = {
    field.name: field.dataType.simpleString()
    for field in spark.table(FACT_TABLE).schema.fields
}

for column_name, expected_type in expected_fact_columns.items():

    actual_type = actual_fact_schema.get(
        column_name, "MISSING"
    )

    record_test(
        f"Schema: {FACT_TABLE}.{column_name}",
        actual_type == expected_type,
        f"Expected: {expected_type}, Actual: {actual_type}"
    )

print("Remaining Gold schema validation completed")


# COMMAND ----------


# TEST 8 - BUSINESS CALCULATION VALIDATION

print("=" * 60)
print("TEST 8: BUSINESS CALCULATION VALIDATION")
print("=" * 60)

fact_df = spark.table(FACT_TABLE)

calculation_df = (
    fact_df
    .withColumn(
        "expected_inventory_value",
        F.round(F.col("price") * F.col("stock"), 2)
    )
    .withColumn(
        "expected_discounted_price",
        F.round(
            F.col("price") *
            (1 - F.col("discount_percentage") / 100),
            2
        ).cast("decimal(18,2)")
    )
)

inventory_errors = calculation_df.filter(
    F.col("inventory_value").isNull()
    | F.col("expected_inventory_value").isNull()
    | (
        F.col("inventory_value") !=
        F.col("expected_inventory_value")
    )
).count()

discount_errors = calculation_df.filter(
    F.col("discounted_price").isNull()
    | F.col("expected_discounted_price").isNull()
    | (
        F.col("discounted_price") !=
        F.col("expected_discounted_price")
    )
).count()

record_test(
    "Inventory value calculation accuracy",
    inventory_errors == 0,
    f"Incorrect records: {inventory_errors}"
)

record_test(
    "Discounted price calculation accuracy",
    discount_errors == 0,
    f"Incorrect records: {discount_errors}"
)

calculation_results = [
    (
        "Inventory value",
        inventory_errors,
        "PASS" if inventory_errors == 0 else "FAIL"
    ),
    (
        "Discounted price",
        discount_errors,
        "PASS" if discount_errors == 0 else "FAIL"
    )
]

display(
    spark.createDataFrame(
        calculation_results,
        [
            "calculation",
            "incorrect_records",
            "test_status"
        ]
    )
)

print("SAMPLE CALCULATION VERIFICATION")

display(
    calculation_df.select(
        "product_id",
        "price",
        "stock",
        "inventory_value",
        "expected_inventory_value",
        "discount_percentage",
        "discounted_price",
        "expected_discounted_price"
    ).limit(10)
)


# COMMAND ----------


# TEST 9 - SILVER AND GOLD RECONCILIATION

print("=" * 60)
print("TEST 9: SILVER AND GOLD RECONCILIATION")
print("=" * 60)

silver_df = spark.table(SILVER_TABLE)
fact_df = spark.table(FACT_TABLE)

missing_in_gold = (
    silver_df.select("product_id")
    .join(
        fact_df.select("product_id"),
        "product_id",
        "left_anti"
    )
    .count()
)

missing_in_silver = (
    fact_df.select("product_id")
    .join(
        silver_df.select("product_id"),
        "product_id",
        "left_anti"
    )
    .count()
)

record_test(
    "Silver products missing in Gold",
    missing_in_gold == 0,
    f"Missing products: {missing_in_gold}"
)

record_test(
    "Gold products missing in Silver",
    missing_in_silver == 0,
    f"Missing products: {missing_in_silver}"
)

joined_df = (
    silver_df.alias("s")
    .join(
        fact_df.alias("g"),
        F.col("s.product_id") ==
        F.col("g.product_id"),
        "inner"
    )
)

comparison_columns = [
    "price",
    "stock",
    "rating",
    "discount_percentage",
    "availability_status"
]

reconciliation_results = [
    (
        "Missing in Gold",
        missing_in_gold,
        "PASS" if missing_in_gold == 0 else "FAIL"
    ),
    (
        "Missing in Silver",
        missing_in_silver,
        "PASS" if missing_in_silver == 0 else "FAIL"
    )
]

for column_name in comparison_columns:

    mismatch_count = joined_df.filter(
        ~F.col(f"s.{column_name}").eqNullSafe(
            F.col(f"g.{column_name}")
        )
    ).count()

    passed = mismatch_count == 0

    reconciliation_results.append((
        column_name,
        mismatch_count,
        "PASS" if passed else "FAIL"
    ))

    record_test(
        f"Silver-Gold reconciliation: {column_name}",
        passed,
        f"Mismatched records: {mismatch_count}"
    )

display(
    spark.createDataFrame(
        reconciliation_results,
        [
            "validation_check",
            "mismatched_records",
            "test_status"
        ]
    )
)


# COMMAND ----------


# TEST 10 - CAPTURE BASELINE BEFORE RERUN

import hashlib
import json

print("=" * 60)
print("BASELINE BEFORE PIPELINE RERUN")
print("=" * 60)

tables_to_test = {
    BRONZE_TABLE: "product_id",
    SILVER_TABLE: "product_id",
    DIM_PRODUCT: "product_id",
    DIM_CATEGORY: "category_key",
    DIM_BRAND: "brand_key",
    FACT_TABLE: "product_id"
}

# Exclude operational timestamps from content comparison

excluded_columns = {
    "ingested_at",
    "processed_at",
    "updated_at",
    "created_at",
    "run_id",
    "ingestion_timestamp",
    "ingestion_date",
    "ingest_date",
    "ingest_timestamp"
}

def capture_table_metrics(table_name, key_column):

    df = spark.table(table_name)

    # Handle raw source ID naming

    if key_column not in df.columns:
        if key_column == "product_id" and "id" in df.columns:
            key_column = "id"
        else:
            raise ValueError(
                f"Key not found in {table_name}"
            )

    total_count = df.count()

    unique_count = (
        df.select(key_column)
        .distinct()
        .count()
    )

    null_keys = df.filter(
        F.col(key_column).isNull()
    ).count()

    business_columns = sorted([
        c for c in df.columns
        if c not in excluded_columns
    ])

    row_hashes = (
        df.select(
            F.sha2(
                F.to_json(
                    F.struct(*[
                        F.col(c)
                        for c in business_columns
                    ]),
                    {"ignoreNullFields": "false"}
                ),
                256
            ).alias("row_hash")
        )
        .orderBy("row_hash")
        .collect()
    )

    content_hash = hashlib.sha256(
        json.dumps([
            row["row_hash"] for row in row_hashes
        ]).encode("utf-8")
    ).hexdigest()

    return {
        "total": total_count,
        "unique": unique_count,
        "duplicates": total_count - unique_count,
        "null_keys": null_keys,
        "content_hash": content_hash
    }

baseline_metrics = {}

baseline_rows = []

for table_name, key_column in tables_to_test.items():

    metrics = capture_table_metrics(
        table_name,
        key_column
    )

    baseline_metrics[table_name] = metrics

    baseline_rows.append((
        table_name.split(".")[-1],
        metrics["total"],
        metrics["unique"],
        metrics["duplicates"],
        metrics["null_keys"],
        metrics["content_hash"][:16]
    ))

display(
    spark.createDataFrame(
        baseline_rows,
        [
            "table_name",
            "total_records",
            "unique_keys",
            "duplicate_records",
            "null_keys",
            "content_fingerprint"
        ]
    )
)

print("Baseline captured successfully")
print("Tables captured:", len(baseline_metrics))


# COMMAND ----------


# COMPARE BASELINE WITH POST-RERUN RESULTS

print("=" * 60)
print("TEST 10: IDEMPOTENCY TESTING")
print("=" * 60)

idempotency_results = []

for table_name, key_column in tables_to_test.items():

    before = baseline_metrics[table_name]

    after = capture_table_metrics(
        table_name,
        key_column
    )

    count_matches = (
        before["total"] == after["total"]
    )

    content_matches = (
        before["content_hash"] ==
        after["content_hash"]
    )

    no_duplicates = after["duplicates"] == 0
    no_null_keys = after["null_keys"] == 0

    passed = (
        count_matches
        and content_matches
        and no_duplicates
        and no_null_keys
    )

    idempotency_results.append((
        table_name.split(".")[-1],
        before["total"],
        after["total"],
        after["duplicates"],
        after["null_keys"],
        "MATCH" if content_matches else "CHANGED",
        "PASS" if passed else "FAIL"
    ))

    record_test(
        f"Idempotency: {table_name}",
        passed,
        (
            f"Before: {before['total']}, "
            f"After: {after['total']}, "
            f"Duplicates: {after['duplicates']}, "
            f"Null keys: {after['null_keys']}, "
            f"Content unchanged: {content_matches}"
        )
    )

display(
    spark.createDataFrame(
        idempotency_results,
        [
            "table_name",
            "before_count",
            "after_count",
            "duplicate_records",
            "null_keys",
            "content_comparison",
            "test_status"
        ]
    )
)


# COMMAND ----------


# FINAL PIPELINE TESTING REPORT

print("=" * 65)
print("E-COMMERCE DATA PIPELINE")
print("FINAL DATA QUALITY AND TESTING REPORT")
print("=" * 65)

test_end_time = datetime.now(timezone.utc)

results = list(TEST_RESULTS.values())

total_tests = len(results)

passed_tests = sum(
    row[1] == "PASS"
    for row in results
)

failed_tests = sum(
    row[1] == "FAIL"
    for row in results
)

success_rate = (
    round(passed_tests / total_tests * 100, 2)
    if total_tests > 0
    else 0
)

overall_status = (
    "PASS"
    if failed_tests == 0 and total_tests > 0
    else "FAIL"
)

print("Test Run ID:", TEST_RUN_ID)
print("Start Time:", TEST_START_TIME)
print("End Time:", test_end_time)

print("-" * 65)

print("Total Tests:", total_tests)
print("Passed Tests:", passed_tests)
print("Failed Tests:", failed_tests)
print("Success Rate:", str(success_rate) + "%")
print("Overall Status:", overall_status)

print("=" * 65)

final_report_df = spark.createDataFrame(
    results,
    [
        "test_name",
        "test_status",
        "details"
    ]
)

print("TEST SUMMARY")

display(
    final_report_df
    .groupBy("test_status")
    .count()
)

print("DETAILED TEST RESULTS")

display(
    final_report_df.orderBy(
        "test_status",
        "test_name"
    )
)

if failed_tests > 0:

    print("FAILED TEST DETAILS")

    display(
        final_report_df.filter(
            F.col("test_status") == "FAIL"
        )
    )

else:

    print("ALL DATA QUALITY TESTS PASSED")
    print("PIPELINE VALIDATION COMPLETED SUCCESSFULLY")

print("=" * 65)


# COMMAND ----------

