-- Databricks notebook source
ALTER TABLE dentsu_case_study.gold.monthly_sales_summary 
RENAME COLUMN gold_processing_time TO ingestion_timestamp_utc_gold;

-- COMMAND ----------

ALTER TABLE dentsu_case_study.gold.product_performance 
RENAME COLUMN gold_processing_time TO ingestion_timestamp_utc_gold;

-- COMMAND ----------

-- Restore all four silver tables to their initial creation state (Version 0)
RESTORE TABLE dentsu_case_study.silver.customer_metrics TO VERSION AS OF 0;
RESTORE TABLE dentsu_case_study.silver.fulfillment_monthly TO VERSION AS OF 0;
RESTORE TABLE dentsu_case_study.silver.inventory_monthly TO VERSION AS OF 0;
RESTORE TABLE dentsu_case_study.silver.orders_shipments_clean TO VERSION AS OF 0;

-- COMMAND ----------

SELECT * FROM dentsu_case_study.gold.monthly_sales_summary

-- COMMAND ----------

SELECT DISTINCT(order_month) FROM dentsu_case_study.silver.orders_shipments_clean
GROUP BY order_month

-- COMMAND ----------

SELECT DISTINCT(order_month) FROM dentsu_case_study.bronze.orders_and_shipments
GROUP BY order_month

-- COMMAND ----------

SELECT DISTINCT(fulfillment_year_month) FROM dentsu_case_study.silver.fulfillment_monthly
GROUP BY fulfillment_year_month