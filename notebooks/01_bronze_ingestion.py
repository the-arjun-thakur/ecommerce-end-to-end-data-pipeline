# Databricks notebook source

import requests
import json
import hashlib
import time
import uuid

from datetime import datetime, timezone
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

# Configuration
API_URL = "https://dummyjson.com/products"
PAGE_SIZE = 50

BRONZE_TABLE = "workspace.bronze.products_raw"
LOG_TABLE = "workspace.monitoring.pipeline_run_logs"

print("Libraries imported successfully")
print("Source:", API_URL)
print("Page size:", PAGE_SIZE)
print("Target table:", BRONZE_TABLE)


# COMMAND ----------


def create_api_session():

    retry_strategy = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True
    )

    adapter = HTTPAdapter(
        max_retries=retry_strategy
    )

    session = requests.Session()

    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


print("API retry configuration is ready")


# COMMAND ----------


def fetch_all_products():

    all_products = []
    skip = 0

    with create_api_session() as session:

        while True:

            response = session.get(
                API_URL,
                params={
                    "limit": PAGE_SIZE,
                    "skip": skip
                },
                timeout=30
            )

            response.raise_for_status()

            data = response.json()

            products = data["products"]
            total = data["total"]

            if not products:
                if skip < total:
                    raise ValueError(
                        "Unexpected empty API page"
                    )
                break

            all_products.extend(products)

            print(
                f"Fetched {len(products)} products "
                f"| skip={skip} "
                f"| total collected={len(all_products)}"
            )

            skip += len(products)

            if skip >= total:
                break

            # Avoid sending requests too quickly
            time.sleep(1)

    return all_products


print("Pagination function is ready")


# COMMAND ----------


def prepare_raw_dataframe(products, run_id):

    records = []
    ingestion_time = datetime.now(timezone.utc)

    for product in products:

        raw_json = json.dumps(
            product,
            sort_keys=True,
            ensure_ascii=False
        )

        record_hash = hashlib.sha256(
            raw_json.encode("utf-8")
        ).hexdigest()

        product_id = product.get("id")

        # Preserve records with invalid IDs for quality checks
        if type(product_id) is int and 0 < product_id < 2**63:
            record_key = f"id:{product_id}"
        else:
            product_id = None
            record_key = f"invalid:{record_hash}"

        records.append((
            record_key,
            product_id,
            raw_json,
            record_hash,
            ingestion_time,
            run_id,
            API_URL
        ))

    schema = T.StructType([
        T.StructField("record_key", T.StringType(), False),
        T.StructField("product_id", T.LongType(), True),
        T.StructField("raw_json", T.StringType(), False),
        T.StructField("record_hash", T.StringType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
        T.StructField("run_id", T.StringType(), False),
        T.StructField("source_url", T.StringType(), False)
    ])

    df = spark.createDataFrame(records, schema)

    # Remove identical records from the same API batch
    df = df.dropDuplicates([
        "record_key",
        "record_hash"
    ])

    # Prevent ambiguous updates for the same product ID
    conflicts = (
        df.groupBy("record_key")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if conflicts > 0:
        raise ValueError(
            "Conflicting records found for the same key"
        )

    return df


print("Raw data preparation function is ready")


# COMMAND ----------


def load_bronze_incrementally(source_df):

    target_df = spark.table(BRONZE_TABLE).select(
        "record_key",
        "record_hash"
    )

    comparison = (
        source_df.alias("s")
        .join(
            target_df.alias("t"),
            F.col("s.record_key") == F.col("t.record_key"),
            "left"
        )
        .select(
            "s.*",
            F.when(
                F.col("t.record_key").isNull(),
                "NEW"
            ).when(
                F.col("s.record_hash") != F.col("t.record_hash"),
                "UPDATED"
            ).otherwise(
                "UNCHANGED"
            ).alias("change_type")
        )
    )

    counts = {
        row["change_type"]: row["count"]
        for row in comparison.groupBy("change_type").count().collect()
    }

    inserted = counts.get("NEW", 0)
    updated = counts.get("UPDATED", 0)
    unchanged = counts.get("UNCHANGED", 0)

    print("New records:", inserted)
    print("Updated records:", updated)
    print("Unchanged records:", unchanged)

    if inserted + updated > 0:

        target = DeltaTable.forName(
            spark,
            BRONZE_TABLE
        )

        (
            target.alias("t")
            .merge(
                source_df.alias("s"),
                "t.record_key = s.record_key"
            )
            .whenMatchedUpdateAll(
                condition="t.record_hash <> s.record_hash"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:
        print("No changes detected. Merge skipped.")

    return inserted, updated, unchanged


print("Incremental loading function is ready")


# COMMAND ----------


def write_run_log(
    run_id,
    stage,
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
        stage,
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

    log_df = spark.createDataFrame(
        log_data,
        schema=log_schema
    )

    log_df.write.mode("append").saveAsTable(
        LOG_TABLE
    )


print("Monitoring function is ready")


# COMMAND ----------


run_id = str(uuid.uuid4())
start_time = datetime.now(timezone.utc)

source_count = 0
inserted = 0
updated = 0
unchanged = 0

print("=" * 50)
print("BRONZE PIPELINE STARTED")
print("Run ID:", run_id)
print("=" * 50)

try:

    # Step 1: Fetch data from API
    products = fetch_all_products()

    source_count = len(products)

    print("Total source records:", source_count)

    if source_count == 0:
        raise ValueError("API returned no products")

    # Step 2: Prepare raw Spark DataFrame
    raw_df = prepare_raw_dataframe(
        products,
        run_id
    )

    # Step 3: Incremental load
    inserted, updated, unchanged = (
        load_bronze_incrementally(raw_df)
    )

    # Step 4: Record successful execution
    write_run_log(
        run_id=run_id,
        stage="BRONZE",
        start_time=start_time,
        source_count=source_count,
        inserted_count=inserted,
        updated_count=updated,
        unchanged_count=unchanged,
        rejected_count=0,
        status="SUCCESS"
    )

    print("=" * 50)
    print("BRONZE PIPELINE COMPLETED SUCCESSFULLY")
    print("=" * 50)

except Exception as e:

    print("Pipeline failed:", str(e))

    write_run_log(
        run_id=run_id,
        stage="BRONZE",
        start_time=start_time,
        source_count=source_count,
        inserted_count=inserted,
        updated_count=updated,
        unchanged_count=unchanged,
        rejected_count=0,
        status="FAILED",
        error_message=str(e)
    )

    raise


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            product_id,
            raw_json,
            record_hash,
            ingested_at
        FROM workspace.bronze.products_raw
        ORDER BY product_id
        LIMIT 10
    """)
)


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT record_key) AS unique_records,
            COUNT(*) - COUNT(DISTINCT record_key)
                AS duplicate_records
        FROM workspace.bronze.products_raw
    """)
)


# COMMAND ----------


display(
    spark.sql("""
        SELECT
            run_id,
            stage,
            source_count,
            inserted_count,
            updated_count,
            unchanged_count,
            status,
            start_time,
            end_time
        FROM workspace.monitoring.pipeline_run_logs
        ORDER BY start_time DESC
    """)
)


# COMMAND ----------

