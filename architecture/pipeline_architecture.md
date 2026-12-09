
# End-to-End Data Pipeline Architecture

## Architecture Overview

This project implements a cloud-based batch data
engineering pipeline using Databricks, PySpark,
Delta Lake and Medallion Architecture.

```mermaid
flowchart TD
    A["DummyJSON REST API"]

    subgraph DB["Databricks Cloud Platform"]
        B["Bronze Layer<br/>Raw Product Ingestion"]
        C["Silver Layer<br/>Cleaning and Validation"]
        D["Gold Layer<br/>Dimensional Modelling"]
        E["Databricks SQL Analytics"]

        B --> C
        C --> D
        D --> E

        W["Databricks Jobs<br/>Scheduled Orchestration"]
        M["Pipeline Monitoring<br/>Execution Logs"]
        T["Data Quality Testing"]

        W -.-> B
        W -.-> C
        W -.-> D

        B -.-> M
        C -.-> M
        D -.-> M

        C -.-> T
        D -.-> T
    end

    A --> B
    E --> F["E-Commerce Inventory Analytics Dashboard"]

    classDef source fill:#2563eb,color:#fff
    classDef bronze fill:#a97142,color:#fff
    classDef silver fill:#c0c0c0,color:#111
    classDef gold fill:#eab308,color:#111
    classDef analytics fill:#0891b2,color:#fff
    classDef control fill:#7c3aed,color:#fff
    classDef dashboard fill:#15803d,color:#fff

    class A source
    class B bronze
    class C silver
    class D gold
    class E analytics
    class W,M,T control
    class F dashboard
```

## Architecture Components

| Component | Technology | Responsibility |
|---|---|---|
| Source | DummyJSON REST API | Product data extraction |
| Processing | Python and PySpark | Data transformation |
| Storage | Delta Lake | Persistent data tables |
| Governance | Unity Catalog | Catalog and schema organization |
| Bronze | Delta tables | Raw product ingestion |
| Silver | Delta tables | Cleaned and validated products |
| Gold | Star schema | Analysis-ready data |
| Analytics | Databricks SQL | Business queries and KPIs |
| Visualization | Databricks Dashboards | Inventory analytics |
| Orchestration | Databricks Jobs | Task dependencies and scheduling |
| Monitoring | Pipeline run logs | Execution tracking |
| Testing | PySpark and SQL | Data quality validation |
| Version control | GitHub | Source code and documentation |

## Data Flow

1. Extract product data from the REST API.
2. Store source records in the Bronze layer.
3. Clean, standardize and validate records in Silver.
4. Build fact and dimension tables in Gold.
5. Execute analytical SQL queries.
6. Visualize business metrics in the dashboard.
7. Automate pipeline execution using Databricks Jobs.
8. Monitor executions and validate data quality.

## Processing Pattern

The pipeline uses scheduled batch processing rather
than real-time streaming. Delta MERGE operations
support repeatable processing and record updates.
