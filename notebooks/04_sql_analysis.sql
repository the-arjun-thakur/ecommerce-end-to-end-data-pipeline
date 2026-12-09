-- Databricks notebook source

SELECT *
FROM workspace.gold.fact_products
LIMIT 5;


-- COMMAND ----------


-- Query 1: Inventory value by category

SELECT
    c.category_name,
    COUNT(*) AS total_products,
    SUM(f.stock) AS total_stock,
    ROUND(AVG(f.price), 2) AS average_price,
    ROUND(SUM(f.inventory_value), 2)
        AS total_inventory_value

FROM workspace.gold.fact_products f

INNER JOIN workspace.gold.dim_category c
    ON f.category_key = c.category_key

GROUP BY c.category_name

ORDER BY total_inventory_value DESC;


-- COMMAND ----------


-- Query 2: Top 10 highest-rated products

SELECT
    p.product_id,
    p.product_name,
    c.category_name,
    b.brand_name,
    f.price,
    f.rating,
    f.stock

FROM workspace.gold.fact_products f

INNER JOIN workspace.gold.dim_product p
    ON f.product_id = p.product_id

INNER JOIN workspace.gold.dim_category c
    ON f.category_key = c.category_key

INNER JOIN workspace.gold.dim_brand b
    ON f.brand_key = b.brand_key

ORDER BY
    f.rating DESC,
    p.product_id ASC

LIMIT 10;


-- COMMAND ----------


-- Query 3: Low-stock product analysis

SELECT
    p.product_id,
    p.product_name,
    c.category_name,
    b.brand_name,
    f.stock,
    f.price,

    CASE
        WHEN f.stock = 0 THEN 'Out of Stock'
        WHEN f.stock <= 5 THEN 'Critical'
        WHEN f.stock <= 10 THEN 'Low Stock'
        ELSE 'Sufficient'
    END AS stock_status

FROM workspace.gold.fact_products f

INNER JOIN workspace.gold.dim_product p
    ON f.product_id = p.product_id

INNER JOIN workspace.gold.dim_category c
    ON f.category_key = c.category_key

INNER JOIN workspace.gold.dim_brand b
    ON f.brand_key = b.brand_key

WHERE f.stock <= 10

ORDER BY
    f.stock ASC,
    p.product_id ASC;


-- COMMAND ----------


-- Query 4: Brand-wise product performance

SELECT
    b.brand_name,
    COUNT(*) AS total_products,
    ROUND(AVG(f.rating), 2) AS average_rating,
    ROUND(AVG(f.price), 2) AS average_price,
    SUM(f.stock) AS total_stock,
    ROUND(SUM(f.inventory_value), 2)
        AS total_inventory_value

FROM workspace.gold.fact_products f

INNER JOIN workspace.gold.dim_brand b
    ON f.brand_key = b.brand_key

WHERE b.brand_name <> 'Unknown'

GROUP BY b.brand_name

ORDER BY
    average_rating DESC,
    total_products DESC,
    b.brand_name ASC;


-- COMMAND ----------


-- Query 5: Discount analysis by category

SELECT
    c.category_name,
    COUNT(*) AS total_products,

    ROUND(AVG(f.price), 2)
        AS average_original_price,

    ROUND(AVG(f.discounted_price), 2)
        AS average_discounted_price,

    ROUND(AVG(f.discount_percentage), 2)
        AS average_discount_percentage,

    ROUND(MAX(f.discount_percentage), 2)
        AS maximum_discount_percentage,

    ROUND(
        AVG(f.price - f.discounted_price),
        2
    ) AS average_savings_per_product

FROM workspace.gold.fact_products f

INNER JOIN workspace.gold.dim_category c
    ON f.category_key = c.category_key

GROUP BY c.category_name

ORDER BY average_discount_percentage DESC;


-- COMMAND ----------


SELECT
    COUNT(*) AS total_products,

    COUNT(DISTINCT category_key)
        AS total_categories,

    SUM(stock) AS total_stock_units,

    ROUND(SUM(inventory_value), 2)
        AS total_inventory_value,

    ROUND(AVG(rating), 2)
        AS average_product_rating,

    COUNT_IF(stock <= 10)
        AS low_stock_products

FROM workspace.gold.fact_products;


-- COMMAND ----------

