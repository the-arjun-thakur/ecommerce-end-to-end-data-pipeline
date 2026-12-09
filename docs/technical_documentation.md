
# Technical Documentation

## 1. Project Overview

The E-Commerce End-to-End Data Pipeline is a
cloud-based data engineering project developed
using Databricks Free Edition.

The objective is to extract product data from
a REST API, transform it into analysis-ready
Delta tables and generate business insights
through SQL analytics and dashboards.

## 2. Technology Stack

- Databricks Free Edition
- Python
- PySpark
- Apache Spark
- Delta Lake
- Unity Catalog
- REST API
- SQL
- Databricks Jobs
- Databricks Dashboards
- GitHub

## 3. Source System

Source: DummyJSON Products API

Endpoint:
https://dummyjson.com/products

Source format: JSON

Extraction method: HTTP GET

Processing type: Batch processing

The initial source dataset contained 194 products.
Record counts may change when the source is updated.

## 4. Cloud Environment

The pipeline uses Databricks serverless compute
and the workspace catalog.

Schemas:

- workspace.bronze
- workspace.silver
- workspace.gold
- workspace.monitoring

## 5. Bronze Layer

Notebook: 01_bronze_ingestion

Responsibilities:

- Connect to the REST API.
- Retrieve product records.
- Handle API response validation.
- Convert source records into Spark DataFrames.
- Store raw product data in Delta tables.
- Record ingestion execution information.

## 6. Silver Layer

Notebook: 02_silver_cleaning

Responsibilities:

- Read Bronze product records.
- Standardize column names.
- Apply appropriate data types.
- Handle missing values.
- Validate business rules.
- Prevent duplicate product records.
- Generate record hashes.
- Store cleaned product records.

Output table:
workspace.silver.products_clean

## 7. Gold Layer

Notebook: 03_gold_modelling

Responsibilities:

- Read validated Silver records.
- Build product dimensions.
- Build category dimensions.
- Build brand dimensions.
- Build product inventory fact records.
- Calculate business measures.
- Merge records into Gold Delta tables.

Output tables:

- workspace.gold.dim_product
- workspace.gold.dim_category
- workspace.gold.dim_brand
- workspace.gold.fact_products

## 8. Incremental Processing

Delta MERGE operations are used to support
record insertion and updates.

Record hashes help identify changes in
product content.

Repeated processing is tested to ensure
that unchanged source data does not
produce duplicate business records.

## 9. Business Calculations

Inventory Value:

price * stock

Discounted Price:

price * (1 - discount_percentage / 100)

Low-stock threshold:

stock <= 10

## 10. SQL Analytics

Notebook: 04_sql_analysis

Analytical use cases:

- Inventory value by category
- Highest-rated products
- Low-stock products
- Brand performance
- Average discount by category
- Overall business KPIs

## 11. Dashboard

Dashboard name:

E-Commerce Inventory Analytics Dashboard

Dashboard components:

- Total products
- Total inventory value
- Average product rating
- Low-stock products
- Inventory value by category
- Top-rated products
- Average discount by category
- Low-stock product details
- Brand performance

## 12. Orchestration

Job name:

ecommerce_end_to_end_pipeline

Task execution order:

1. bronze_ingestion
2. silver_cleaning
3. gold_modelling

Each downstream task depends on successful
completion of its upstream task.

The workflow supports scheduled execution,
task retries and run monitoring.

## 13. Monitoring

Notebook: 05_pipeline_monitoring

Monitoring table:

workspace.monitoring.pipeline_run_logs

Monitoring information includes:

- Run identifier
- Pipeline stage
- Start and end timestamps
- Source record count
- Inserted records
- Updated records
- Unchanged records
- Rejected records
- Execution status
- Error messages

## 14. Data Quality Testing

Notebook: 06_pipeline_testing

Testing covers:

- Table existence
- Record count validation
- Null value validation
- Duplicate detection
- Business rule validation
- Schema validation
- Referential integrity
- Business calculation accuracy
- Silver and Gold reconciliation
- Repeat execution and idempotency

## 15. Security

- No credentials should be stored in GitHub.
- Personal account details should be removed
  from public documentation.
- Workspace-specific configuration must be
  reviewed before sharing.
- The source API is a demonstration dataset.

## 16. Project Limitations

- The source is a simulated e-commerce dataset.
- Processing is batch-based rather than streaming.
- Inventory value represents estimated stock value,
  not actual sales revenue.
- Cloud compute and scheduling are subject to
  Databricks Free Edition limitations.
- The project is designed for a small dataset.
- Production-scale deployment would require
  additional security and scalability controls.

## 17. Future Enhancements

- Historical inventory tracking
- Change data capture
- Slowly changing dimensions
- Automated deployment using CI/CD
- Infrastructure as code
- Advanced data quality alerting
- Larger production data sources
