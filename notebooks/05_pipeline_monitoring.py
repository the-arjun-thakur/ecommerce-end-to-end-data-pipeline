# Databricks notebook source

# Import required libraries
from pyspark.sql import functions as F

# Monitoring table configuration
LOG_TABLE = "workspace.monitoring.pipeline_run_logs"

print("RECENT PIPELINE EXECUTION LOGS")
print("=" * 60)

display(
    spark.sql("""
        SELECT
            run_id,
            stage,
            status,
            source_count,
            inserted_count,
            updated_count,
            unchanged_count,
            rejected_count,
            start_time,
            end_time,
            ROUND(
                (
                    UNIX_TIMESTAMP(end_time) -
                    UNIX_TIMESTAMP(start_time)
                ) / 60.0,
                2
            ) AS duration_minutes
        FROM workspace.monitoring.pipeline_run_logs
        ORDER BY start_time DESC
        LIMIT 20
    """)
)


# COMMAND ----------


print("PIPELINE PERFORMANCE METRICS")
print("=" * 60)

display(
    spark.sql("""
        SELECT
            stage,
            COUNT(*) AS total_runs,

            COUNT_IF(UPPER(status) = 'SUCCESS')
                AS successful_runs,

            COUNT_IF(UPPER(status) = 'FAILED')
                AS failed_runs,

            ROUND(
                100.0 *
                COUNT_IF(UPPER(status) = 'SUCCESS')
                / COUNT(*),
                2
            ) AS success_rate_percentage,

            ROUND(
                AVG(
                    UNIX_TIMESTAMP(end_time) -
                    UNIX_TIMESTAMP(start_time)
                ) / 60.0,
                2
            ) AS average_duration_minutes

        FROM workspace.monitoring.pipeline_run_logs
        GROUP BY stage
        ORDER BY stage
    """)
)


# COMMAND ----------


print("PIPELINE FAILURE MONITORING")
print("=" * 60)

display(
    spark.sql("""
        SELECT
            run_id,
            stage,
            status,
            error_message,
            start_time,
            end_time

        FROM workspace.monitoring.pipeline_run_logs

        WHERE UPPER(status) = 'FAILED'

        ORDER BY start_time DESC
    """)
)


# COMMAND ----------


print("POST-AUTOMATION TABLE VERIFICATION")
print("=" * 60)

display(
    spark.sql("""
        SELECT
            'Bronze' AS layer,
            'products_raw' AS table_name,
            COUNT(*) AS total_records
        FROM workspace.bronze.products_raw

        UNION ALL

        SELECT
            'Silver',
            'products_clean',
            COUNT(*)
        FROM workspace.silver.products_clean

        UNION ALL

        SELECT
            'Gold',
            'dim_product',
            COUNT(*)
        FROM workspace.gold.dim_product

        UNION ALL

        SELECT
            'Gold',
            'dim_category',
            COUNT(*)
        FROM workspace.gold.dim_category

        UNION ALL

        SELECT
            'Gold',
            'dim_brand',
            COUNT(*)
        FROM workspace.gold.dim_brand

        UNION ALL

        SELECT
            'Gold',
            'fact_products',
            COUNT(*)
        FROM workspace.gold.fact_products
    """)
)


# COMMAND ----------

