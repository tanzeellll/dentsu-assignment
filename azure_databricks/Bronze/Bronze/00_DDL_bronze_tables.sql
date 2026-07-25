-- Databricks notebook source
USE CATALOG dentsu_case_study;
USE SCHEMA bronze;

-- COMMAND ----------

DROP TABLE IF EXISTS orders_and_shipments;
DROP TABLE IF EXISTS inventory;
DROP TABLE IF EXISTS fulfillment;

-- COMMAND ----------

-- DBTITLE 1,TEST
-- MAGIC %python
-- MAGIC
-- MAGIC dbutils.fs.ls("abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/orders_and_shipments/year=2026/month=07/")

-- COMMAND ----------

-- DBTITLE 1,TEST
-- MAGIC %python
-- MAGIC
-- MAGIC # Read all parquet files recursively from the root container path
-- MAGIC bronze_path = "abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/orders_and_shipments/year=2026/month=07/MUM_orders_20260701.parquet"
-- MAGIC
-- MAGIC df_orders_preview = spark.read.parquet(bronze_path)
-- MAGIC
-- MAGIC # Display the schema and the first 10 rows to inspect the data
-- MAGIC df_orders_preview.printSchema()
-- MAGIC display(df_orders_preview.limit(10))

-- COMMAND ----------

-- 1. Register the Orders Table
CREATE TABLE IF NOT EXISTS orders_and_shipments
USING PARQUET
LOCATION 'abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/orders_and_shipments/';

-- COMMAND ----------

-- 2. Register the Inventory Table
CREATE TABLE IF NOT EXISTS inventory
USING PARQUET
LOCATION 'abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/inventory/';

-- COMMAND ----------

-- 3. Register the Fulfillment Table
CREATE TABLE IF NOT EXISTS fulfillment
USING PARQUET
LOCATION 'abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/fulfillment/';

-- COMMAND ----------

-- 4. Register the Product Table
-- CREATE TABLE IF NOT EXISTS dim_product
-- USING PARQUET
-- LOCATION 'abfss://bronze@adlsdentsudataengprod.dfs.core.windows.net/adb/product/';

-- COMMAND ----------

REFRESH TABLE dentsu_case_study.bronze.orders_and_shipments;
REFRESH TABLE dentsu_case_study.bronze.inventory;
REFRESH TABLE dentsu_case_study.bronze.fulfillment;
-- REFRESH TABLE dentsu_case_study.bronze.dim_product;

-- COMMAND ----------

SELECT * FROM dentsu_case_study.bronze.orders_and_shipments LIMIT 10;

-- COMMAND ----------

SELECT * FROM dentsu_case_study.bronze.inventory LIMIT 10;

-- COMMAND ----------

SELECT * FROM dentsu_case_study.bronze.fulfillment LIMIT 10;