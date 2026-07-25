-- Databricks notebook source
USE CATALOG dentsu_case_study;
USE SCHEMA bronze;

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