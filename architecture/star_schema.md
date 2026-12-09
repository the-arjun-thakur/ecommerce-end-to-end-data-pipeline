
# Gold Layer - Star Schema

## Data Model Overview

The Gold layer contains three dimension tables
and one product inventory fact table.

```mermaid
erDiagram
    DIM_PRODUCT ||--o| FACT_PRODUCTS : product_id
    DIM_CATEGORY ||--o{ FACT_PRODUCTS : category_key
    DIM_BRAND ||--o{ FACT_PRODUCTS : brand_key

    DIM_PRODUCT {
        bigint product_id PK
        string product_name
        string description
        string sku
        string record_hash
        timestamp updated_at
    }

    DIM_CATEGORY {
        string category_key PK
        string category_name
        timestamp updated_at
    }

    DIM_BRAND {
        string brand_key PK
        string brand_name
        timestamp updated_at
    }

    FACT_PRODUCTS {
        bigint product_id PK,FK
        string category_key FK
        string brand_key FK
        decimal price
        double discount_percentage
        decimal discounted_price
        double rating
        bigint stock
        decimal inventory_value
        string availability_status
        string record_hash
        timestamp updated_at
    }
```

## Fact Table Grain

One current inventory record per product.

## Dimension Tables

- dim_product: Product descriptive information.
- dim_category: Product category information.
- dim_brand: Product brand information.

## Fact Table

fact_products contains numeric measures and
dimension references for product inventory analytics.

## Business Calculations

Inventory Value = Price x Stock

Discounted Price =
Price x (1 - Discount Percentage / 100)

## Relationships

- Product dimension to fact: one-to-zero-or-one.
- Category dimension to fact: one-to-many.
- Brand dimension to fact: one-to-many.

The keys shown in the diagram are logical keys.
Uniqueness and referential integrity are verified
through pipeline testing.
```

## Data Model Benefits

- Simplified analytical queries.
- Consistent product, category and brand information.
- Reduced repetition of descriptive attributes.
- Clear separation of dimensions and measures.
- Support for inventory and product analytics.
