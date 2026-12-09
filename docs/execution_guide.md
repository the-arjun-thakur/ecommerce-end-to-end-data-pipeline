
# Project Execution Guide

## Prerequisites

- Databricks account
- Access to serverless compute
- Access to a writable Unity Catalog catalog
- Internet access to the DummyJSON API
- Access to a SQL warehouse for dashboard queries

## Step 1 - Download the Repository

Open the GitHub repository.

Select Code and then Download ZIP.

Extract the downloaded archive.

## Step 2 - Prepare Databricks

1. Sign in to Databricks.
2. Open Workspace.
3. Create a project folder named
   ecommerce_data_pipeline.
4. Import the source notebooks from
   the repository's notebooks folder.

## Step 3 - Review Configuration

Review catalog names, schema names and
table names in the notebooks.

The original project uses the workspace catalog.

If another catalog is used, update all
corresponding references consistently.

## Step 4 - Initialize the Environment

Open 00_setup.

Connect to available compute.

Execute Run all.

Verify that the required schemas and
supporting tables are created.

## Step 5 - Execute Bronze Ingestion

Open 01_bronze_ingestion.

Execute Run all.

Verify API extraction and Bronze table creation.

## Step 6 - Execute Silver Processing

Open 02_silver_cleaning.

Execute Run all.

Verify cleaned product records.

## Step 7 - Execute Gold Modelling

Open 03_gold_modelling.

Execute Run all.

Verify the fact and dimension tables.

## Step 8 - Execute SQL Analytics

Open 04_sql_analysis.

Execute the analytical queries.

Review the business metrics and results.

## Step 9 - Configure the Dashboard

Import the dashboard export if available.

Otherwise recreate the dashboard using the
analytical SQL queries.

Select an available SQL warehouse.

Review and update dataset references.

## Step 10 - Configure Orchestration

Open Jobs & Pipelines.

Create a job named:

ecommerce_end_to_end_pipeline

Configure three notebook tasks:

1. bronze_ingestion
2. silver_cleaning
3. gold_modelling

Set silver_cleaning to depend on bronze_ingestion.

Set gold_modelling to depend on silver_cleaning.

Select available compute.

Configure scheduling and retries.

Run the complete job.

Verify successful execution of all tasks.

## Step 11 - Monitor the Pipeline

Open 05_pipeline_monitoring.

Execute the monitoring queries.

Review run status, record counts and errors.

## Step 12 - Validate Data Quality

Open 06_pipeline_testing.

Execute testing cells in the documented order.

Capture the baseline before repeat execution.

Run the automated pipeline again.

Compare baseline and post-run metrics.

Review the final data quality report.

Do not run all testing cells blindly because
idempotency testing requires an intervening
pipeline execution.

## Important Notes

- Source data may change over time.
- Workspace-specific paths must be updated.
- Compute and warehouse identifiers differ
  between Databricks accounts.
- Dashboard and job exports may require
  configuration changes before reuse.
- Review cloud resource limits before enabling
  recurring scheduled execution.
