-- Databricks notebook source
USE CATALOG dentsu_case_study;
USE SCHEMA gold;

-- COMMAND ----------

DROP TABLE IF EXISTS monthly_sales_summary;
DROP TABLE IF EXISTS product_performance;