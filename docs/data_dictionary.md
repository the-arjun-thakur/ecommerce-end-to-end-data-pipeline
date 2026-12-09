
# Data Dictionary

## 1. Bronze Layer

The Bronze layer stores raw product records
retrieved from the source API.

The exact source fields and ingestion metadata
are defined in the Bronze ingestion notebook.

## 2. Silver Layer

Table: workspace.silver.products_clean

| Column | Data Type | Description |
|---|---|---|
| product_id | BIGINT | Unique product identifier |
| product_name | STRING | Product name |
| description | STRING | Product description |
| category | STRING | Product category |
| brand | STRING | Product brand |
| price | DECIMAL(18,2) | Original unit price |
| discount_percentage | DOUBLE | Discount percentage |
| rating | DOUBLE | Product rating |
| stock | BIGINT | Available inventory quantity |
| sku | STRING | Stock keeping unit |
| availability_status | STRING | Product availability |
| record_hash | STRING | Record change detection hash |
| ingested_at | TIMESTAMP | Source ingestion timestamp |
| processed_at | TIMESTAMP | Silver processing timestamp |

## 3. Gold Product Dimension

Table: workspace.gold.dim_product

| Column | Data Type | Description |
|---|---|---|
| product_id | BIGINT | Product identifier |
| product_name | STRING | Product name |
| description | STRING | Product description |
| sku | STRING | Stock keeping unit |
| record_hash | STRING | Record content hash |
| updated_at | TIMESTAMP | Last update timestamp |

## 4. Gold Category Dimension

Table: workspace.gold.dim_category

| Column | Data Type | Description |
|---|---|---|
| category_key | STRING | Category identifier |
| category_name | STRING | Category name |
| updated_at | TIMESTAMP | Last update timestamp |

## 5. Gold Brand Dimension

Table: workspace.gold.dim_brand

| Column | Data Type | Description |
|---|---|---|
| brand_key | STRING | Brand identifier |
| brand_name | STRING | Brand name |
| updated_at | TIMESTAMP | Last update timestamp |

## 6. Gold Fact Table

Table: workspace.gold.fact_products

Grain: One current inventory record per product.

| Column | Data Type | Description |
|---|---|---|
| product_id | BIGINT | Product dimension reference |
| category_key | STRING | Category dimension reference |
| brand_key | STRING | Brand dimension reference |
| price | DECIMAL(18,2) | Original product price |
| discount_percentage | DOUBLE | Product discount percentage |
| discounted_price | DECIMAL(18,2) | Price after discount |
| rating | DOUBLE | Product rating |
| stock | BIGINT | Available stock quantity |
| inventory_value | DECIMAL(28,2) | Price multiplied by stock |
| availability_status | STRING | Product availability |
| record_hash | STRING | Record change detection hash |
| updated_at | TIMESTAMP | Last update timestamp |

## 7. Monitoring Table

Table: workspace.monitoring.pipeline_run_logs

| Column | Data Type | Description |
|---|---|---|
| run_id | STRING | Execution identifier |
| stage | STRING | Pipeline processing stage |
| start_time | TIMESTAMP | Execution start time |
| end_time | TIMESTAMP | Execution end time |
| source_count | BIGINT | Source records processed |
| inserted_count | BIGINT | Inserted record count |
| updated_count | BIGINT | Updated record count |
| unchanged_count | BIGINT | Unchanged record count |
| rejected_count | BIGINT | Rejected record count |
| status | STRING | Execution status |
| error_message | STRING | Execution error details |

## 8. Business Metrics

| Metric | Definition |
|---|---|
| Total products | Number of product fact records |
| Total inventory value | Sum of inventory_value |
| Average rating | Average product rating |
| Low-stock products | Products with stock <= 10 |
| Average discount | Average discount percentage |

## 9. Logical Keys

- Product: product_id
- Category: category_key
- Brand: brand_key

Logical key uniqueness and referential integrity
are validated through the pipeline testing notebook.
