-- Databricks notebook source
-- MAGIC %md
-- MAGIC # S02 Star Schema lab (IvyFresh): Spark SQL code from the video
-- MAGIC
-- MAGIC Extracted from the video, starting at 01:10:00. Check every cell before you use it.
-- MAGIC
-- MAGIC Lab steps on the trainer slides: **A to D** files, notebook, bronze tables, dimension tables. **E** the fact table. **F and G** query the star schema and save to GitHub.
-- MAGIC
-- MAGIC Raw files in the video: the Volume `/Volumes/workspace/default/raw/` holds customers.csv, orders.csv, order_items.csv, products.csv and stores.csv.
-- MAGIC
-- MAGIC Check values shown in the video: `fact_order_line` has 49,810 rows, and the line amounts add up to 6,384,914.80, the same as the orders table.
-- MAGIC
-- MAGIC **Not in the extracted code, so create these first:** `orders_bronze`

-- COMMAND ----------

-- [video 01:18:30 - 01:38:32] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.order_items_bronze AS
SELECT * FROM read_files('/Volumes/workspace/default/raw/order_items.csv', format => 'csv', header => true);

-- COMMAND ----------

-- [video 01:18:30 - 01:38:32] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.customers_bronze AS
SELECT * FROM read_files('/Volumes/workspace/default/raw/customers.csv', format => 'csv', header => true);

-- COMMAND ----------

-- [video 01:18:30 - 01:38:32] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.products_bronze AS
SELECT * FROM read_files('/Volumes/workspace/default/raw/products.csv', format => 'csv', header => true);

-- COMMAND ----------

-- [video 01:21:00 - 01:24:00] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.stores_bronze AS
SELECT * FROM read_files('/Volumes/workspace/default/raw/stores.csv', format => 'csv', header => true);

-- COMMAND ----------

-- [video 01:22:20 - 01:25:32] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.dim_customer (
  customer_sk  BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id  STRING,
  full_name  STRING,
  city  STRING,
  loyalty_tier  STRING,
  signup_date  DATE,
  valid_from  DATE,
  valid_to  DATE,
  is_current  BOOLEAN
);

INSERT INTO workspace.default.dim_customer
  (customer_id, full_name, city, loyalty_tier, signup_date, valid_from, valid_to, is_current)
SELECT customer_id, full_name, city, loyalty_tier,
       CAST(signup_date AS DATE), CAST(signup_date AS DATE), CAST(NULL AS DATE), TRUE
FROM workspace.default.customers_bronze;

-- COMMAND ----------

-- [video 01:26:14 - 01:28:38] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.dim_product (
  product_sk  BIGINT GENERATED ALWAYS AS IDENTITY,
  product_id  STRING,
  product_name  STRING,
  category  STRING,
  pack_size  STRING,
  mrp  DECIMAL(10,2),
  selling_price  DECIMAL(10,2)
);

INSERT INTO workspace.default.dim_product
  (product_id, product_name, category, pack_size, mrp, selling_price)
SELECT product_id, product_name, category, pack_size,
       CAST(mrp AS DECIMAL(10,2)), CAST(selling_price AS DECIMAL(10,2))
FROM workspace.default.products_bronze;

-- COMMAND ----------

-- [video 01:27:18 - 01:28:38] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.dim_store (
  store_sk    BIGINT GENERATED ALWAYS AS IDENTITY,
  store_id    STRING,
  city        STRING,
  area        STRING,
  opened_date DATE
);

INSERT INTO workspace.default.dim_store (store_id, city, area, opened_date)
SELECT store_id, city, area, CAST(opened_date AS DATE)
FROM workspace.default.stores_bronze;

-- COMMAND ----------

-- [video 01:27:18 - 01:31:38] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.dim_date AS
SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
       d                                       AS full_date,
       date_format(d, 'EEEE')                  AS day_name,
       dayofweek(d) IN (1, 7)                  AS is_weekend,
       month(d)                                AS month_num,
       year(d)                                 AS year_num
FROM (SELECT explode(sequence(DATE'2026-10-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d);
-- dayofweek(): 1 = Sunday, 7 = Saturday

-- COMMAND ----------

-- [video 01:28:50 - 01:31:38] source: S02_Star_Schema
CREATE OR REPLACE TABLE workspace.default.fact_order_line AS
SELECT oi.order_id,
       oi.line_no,
       c.customer_sk,
       p.product_sk,
       s.store_sk,
       CAST(date_format(o.order_ts, 'yyyyMMdd') AS INT) AS date_key,
       o.order_status,
       oi.quantity,
       CAST(oi.unit_price AS DECIMAL(10,2))             AS unit_price,
       CAST(oi.quantity * oi.unit_price AS DECIMAL(12,2)) AS line_amount
FROM workspace.default.order_items_bronze oi
JOIN workspace.default.orders_bronze o ON oi.order_id = o.order_id
JOIN workspace.default.dim_customer c  ON o.customer_id = c.customer_id AND c.is_current
JOIN workspace.default.dim_product  p  ON oi.product_id = p.product_id
JOIN workspace.default.dim_store    s  ON o.store_id = s.store_id;

-- COMMAND ----------

-- [video 01:30:36 - 01:35:48] source: S02_Star_Schema
-- 1. Grain check: exactly one row per order line (expect 0 rows back)
SELECT order_id, line_no, COUNT(*) FROM workspace.default.fact_order_line
GROUP BY order_id, line_no HAVING COUNT(*) > 1;

-- 2. Row count and reconciliation with the orders table
SELECT COUNT(*) AS line_rows, SUM(line_amount) AS total_amount
FROM workspace.default.fact_order_line;             -- 49810 and 6384914.80

SELECT SUM(order_amount) FROM workspace.default.orders_bronze;   -- 6384914.80

-- COMMAND ----------

-- [video 01:30:36 - 01:37:02] source: S02_Star_Schema
SELECT s.city, p.category, SUM(f.line_amount) AS revenue
FROM workspace.default.fact_order_line f
JOIN workspace.default.dim_store   s ON f.store_sk   = s.store_sk
JOIN workspace.default.dim_product p ON f.product_sk = p.product_sk
WHERE f.order_status = 'DELIVERED'
GROUP BY s.city, p.category
ORDER BY revenue DESC;

-- COMMAND ----------

-- [video 01:31:50 - 01:33:40] source: S02_Trainer_Deck (PowerPoint slide 20 of 23)
CREATE OR REPLACE TABLE fact_order_line AS
SELECT oi.order_id, oi.line_no,
       c.customer_sk, p.product_sk, s.store_sk,
       CAST(date_format(o.order_ts, 'yyyyMMdd')
            AS INT) AS date_key,
       o.order_status, oi.quantity,
       CAST(oi.quantity * oi.unit_price
            AS DECIMAL(12,2)) AS line_amount
FROM order_items_bronze oi
JOIN orders_bronze o ON oi.order_id = o.order_id
JOIN dim_customer c
  ON o.customer_id = c.customer_id AND c.is_current
JOIN dim_product p ON oi.product_id = p.product_id
JOIN dim_store s ON o.store_id = s.store_id;
