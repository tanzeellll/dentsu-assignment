-- Databricks notebook source
USE CATALOG dentsu_case_study;
USE SCHEMA silver;

-- COMMAND ----------

DROP TABLE IF EXISTS orders_shipments_clean;
DROP TABLE IF EXISTS customer_metrics;
DROP TABLE IF EXISTS inventory_monthly;
DROP TABLE IF EXISTS fulfillment_monthly;