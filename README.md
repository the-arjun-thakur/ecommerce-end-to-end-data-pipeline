
# E-Commerce End-to-End Data Pipeline

An end-to-end cloud data engineering project
that transforms raw e-commerce product data
from a REST API into analysis-ready Delta
tables using Databricks, PySpark and
Medallion Architecture.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-003366)
![SQL](https://img.shields.io/badge/SQL-025E8C)
![GitHub](https://img.shields.io/badge/GitHub-181717?logo=github)

## Project Overview

This project demonstrates the complete lifecycle
of a cloud-based data engineering solution,
from source data extraction to business analytics.

The pipeline extracts product information from
the DummyJSON REST API, processes it through
Bronze, Silver and Gold layers, and provides
business insights through SQL queries and an
interactive Databricks dashboard.

The project also includes automated orchestration,
pipeline monitoring, data quality testing and
technical documentation.

## Project Objectives

- Build an end-to-end cloud data pipeline.
- Extract data from an external REST API.
- Implement Medallion Architecture.
- Clean and validate source data.
- Create analysis-ready fact and dimension tables.
- Support repeatable Delta Lake processing.
- Generate business analytics and dashboards.
- Automate pipeline execution.
- Monitor pipeline performance and failures.
- Validate data quality and repeatability.

## Architecture

```mermaid
flowchart TD
    A[DummyJSON REST API]
    B[Bronze - Raw Data]
    C[Silver - Clean Data]
    D[Gold - Fact and Dimensions]
    E[SQL Analytics]
    F[Inventory Analytics Dashboard]

    A --> B --> C --> D --> E --> F

    G[Databricks Jobs]
    H[Pipeline Monitoring]
    I[Data Quality Testing]

    G -.-> B
    G -.-> C
    G -.-> D

    B -.-> H
    C -.-> H
    D -.-> H

    C -.-> I
    D -.-> I

    style A fill:#2563eb,color:#fff
    style B fill:#a97142,color:#fff
    style C fill:#c0c0c0,color:#111
    style D fill:#eab308,color:#111
    style E fill:#0891b2,color:#fff
    style F fill:#15803d,color:#fff
    style G fill:#7c3aed,color:#fff
    style H fill:#7c3aed,color:#fff
    style I fill:#7c3aed,color:#fff
```

[Detailed Pipeline Architecture](architecture/pipeline_architecture.md)

[Gold Layer Star Schema](architecture/star_schema.md)

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Cloud data platform |
| Python | API extraction and processing |
| PySpark | Data transformations |
| Apache Spark | Distributed data processing |
| Delta Lake | Reliable table storage |
| Unity Catalog | Data organization and governance |
| SQL | Analytical queries |
| Databricks Jobs | Workflow automation |
| Databricks Dashboards | Business visualization |
| GitHub | Version control and documentation |

## Data Source

Source: DummyJSON Products API

Endpoint:
https://dummyjson.com/products

Data format: JSON

Processing method: Batch ingestion

The initial project dataset contained 194 products.

Product information includes:

- Product identifier
- Product name
- Description
- Category
- Brand
- Price
- Discount percentage
- Rating
- Stock quantity
- SKU
- Availability status

## Medallion Architecture

### Bronze Layer

The Bronze layer ingests raw product data
from the source API and stores it in Delta
tables for downstream processing.

### Silver Layer

The Silver layer cleans and standardizes
product records, validates data types,
handles missing values and prevents
duplicate product records.

Output:

workspace.silver.products_clean

### Gold Layer

The Gold layer creates a dimensional model
for business analytics.

| Table | Purpose |
|---|---|
| dim_product | Product attributes |
| dim_category | Product categories |
| dim_brand | Product brands |
| fact_products | Product inventory measures |

All Gold tables are stored in workspace.gold.

## Business Calculations

Inventory Value = Price x Stock

Discounted Price =
Price x (1 - Discount Percentage / 100)

Low-stock products are identified using
a stock threshold of 10 units or fewer.

## SQL Analytics

The project supports the following use cases:

1. Inventory value by product category.
2. Highest-rated products.
3. Low-stock product identification.
4. Brand-level performance.
5. Average discount by category.
6. Overall inventory business KPIs.

## Dashboard

Dashboard name:

E-Commerce Inventory Analytics Dashboard

### Observed Dashboard Results

| Metric | Observed Value |
|---|---:|
| Total products | 194 |
| Total inventory value | Approximately $17.17 million |
| Average product rating | 3.80 / 5 |
| Low-stock products | 28 |

These values represent the captured project
dataset and may change during future API refreshes.

Inventory value represents estimated stock value,
not realized sales revenue.

### Dashboard Overview

![Dashboard Overview](dashboard/dashboard_overview.png)

### Detailed Inventory and Brand Analysis

![Dashboard Details](dashboard/dashboard_details.png)

## Workflow Orchestration

Job name:

ecommerce_end_to_end_pipeline

```mermaid
flowchart LR
    A[bronze_ingestion]
    B[silver_cleaning]
    C[gold_modelling]

    A --> B --> C
```

The workflow executes notebook tasks in
dependency order using serverless compute.

Features include:

- Scheduled batch execution
- Task dependencies
- Retry configuration
- Run history
- Failure inspection
- Manual execution and repair

## Pipeline Monitoring

Monitoring table:

workspace.monitoring.pipeline_run_logs

Execution monitoring captures:

- Pipeline run identifier
- Processing stage
- Execution timestamps
- Source record counts
- Inserted and updated records
- Unchanged and rejected records
- Execution status
- Error messages

## Data Quality Testing

The project includes validation for:

- Table existence
- Record count reconciliation
- Required field null checks
- Duplicate record detection
- Business rule validation
- Schema validation
- Referential integrity
- Inventory calculation accuracy
- Discount calculation accuracy
- Silver and Gold reconciliation
- Repeat execution and idempotency

The actual test outcomes are recorded in
the final pipeline testing report.

[Testing Documentation](docs/testing_report.md)

## Repository Structure

    ecommerce-end-to-end-data-pipeline/
    |
    |-- architecture/
    |   |-- pipeline_architecture.md
    |   |-- star_schema.md
    |
    |-- notebooks/
    |   |-- 00_setup
    |   |-- 01_bronze_ingestion
    |   |-- 02_silver_cleaning
    |   |-- 03_gold_modelling
    |   |-- 04_sql_analysis
    |   |-- 05_pipeline_monitoring
    |   |-- 06_pipeline_testing
    |
    |-- docs/
    |   |-- technical_documentation.md
    |   |-- data_dictionary.md
    |   |-- testing_report.md
    |   |-- execution_guide.md
    |
    |-- dashboard/
    |-- orchestration/
    |-- screenshots/
    |-- README.md
    |-- .gitignore

## Notebook Execution Order

| Order | Notebook | Responsibility |
|---|---|---|
| 1 | 00_setup | Initialize environment |
| 2 | 01_bronze_ingestion | Extract raw API data |
| 3 | 02_silver_cleaning | Clean and validate data |
| 4 | 03_gold_modelling | Build analytical tables |
| 5 | 04_sql_analysis | Execute business queries |
| 6 | 05_pipeline_monitoring | Monitor pipeline runs |
| 7 | 06_pipeline_testing | Validate data quality |

## How to Run the Project

1. Create or sign in to a Databricks account.
2. Download this GitHub repository.
3. Import the notebooks into Databricks.
4. Review workspace-specific configuration.
5. Execute the setup notebook.
6. Execute Bronze, Silver and Gold notebooks.
7. Run SQL analytical queries.
8. Configure or import the dashboard.
9. Configure the automated workflow.
10. Execute monitoring and testing notebooks.

[Complete Execution Guide](docs/execution_guide.md)

## Documentation

- [Technical Documentation](docs/technical_documentation.md)
- [Data Dictionary](docs/data_dictionary.md)
- [Pipeline Architecture](architecture/pipeline_architecture.md)
- [Star Schema](architecture/star_schema.md)
- [Testing Report](docs/testing_report.md)
- [Execution Guide](docs/execution_guide.md)

## Key Engineering Concepts Demonstrated

- REST API integration
- ETL pipeline development
- Medallion Architecture
- Distributed data processing
- Delta Lake tables
- Incremental record processing
- Record hashing
- Dimensional data modelling
- Star schema design
- Workflow orchestration
- Pipeline observability
- Data quality validation
- Idempotent processing
- Business intelligence
- Technical documentation

## Limitations

This project uses a simulated e-commerce
dataset and Databricks Free Edition.

It is intended as a practical data engineering
assignment and portfolio project rather than
a production-scale commercial deployment.

## Future Improvements

- Real-time streaming ingestion
- Historical inventory tracking
- Slowly changing dimensions
- Change data capture
- Automated CI/CD deployment
- Infrastructure as code
- Advanced monitoring and alerting

## Author

Developed as an end-to-end cloud data
engineering assignment.

## Acknowledgements

- Databricks
- Apache Spark
- Delta Lake
- DummyJSON
- GitHub

## Final Assignment Report

The complete project report includes the system architecture,
data pipeline implementation, dimensional modelling, analytics,
workflow automation, monitoring and data quality testing.

[Download Final Assignment Report](docs/Ecommerce_Data_Pipeline_Assignment_Report.docx)

## Author

**Arjun Thakur**

Email: arjunthakurji3@gmail.com

