-- Databricks notebook source
-- Drop Gold Tables
DROP TABLE IF EXISTS dentsu_case_study.gold.monthly_sales_summary;
DROP TABLE IF EXISTS dentsu_case_study.gold.product_performance;

-- Drop Silver Tables
DROP TABLE IF EXISTS dentsu_case_study.silver.orders_shipments_clean;
DROP TABLE IF EXISTS dentsu_case_study.silver.customer_metrics;
DROP TABLE IF EXISTS dentsu_case_study.silver.inventory_monthly;
DROP TABLE IF EXISTS dentsu_case_study.silver.fulfillment_monthly;

-- Drop Bronze Tables
DROP TABLE IF EXISTS dentsu_case_study.bronze.orders_and_shipments;
DROP TABLE IF EXISTS dentsu_case_study.bronze.inventory;
DROP TABLE IF EXISTS dentsu_case_study.bronze.fulfillment;