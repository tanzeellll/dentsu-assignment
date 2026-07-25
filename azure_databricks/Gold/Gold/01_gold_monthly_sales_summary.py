# Databricks notebook source
# Imports
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. PARAMETERS & INPUT VALIDATION
# -------------------------------------------------------------------------
# Define widget parameter for lineage tracking
dbutils.widgets.text("pipeline_run_id", "manual_run")
pipeline_run_id = dbutils.widgets.get("pipeline_run_id")

print(f"Processing gold_monthly_sales_summary | Pipeline Run ID: {pipeline_run_id}")

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. READ SILVER SOURCE DATA
# -------------------------------------------------------------------------
# Read cleaned orders dataset from Silver Managed Table
df_silver_orders = spark.read.table("dentsu_case_study.silver.orders_shipments_clean")

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. TRANSFORMATION & METRIC CALCULATIONS
# -------------------------------------------------------------------------
import warnings

# Aggregate base sales metrics at Year-Month grain
df_monthly_base = df_silver_orders.groupBy("order_year_month").agg(
    F.sum("net_sales").alias("total_revenue"),
    F.countDistinct("order_id").alias("total_orders"),
    F.count("order_item_id").alias("total_units_sold"),
    F.countDistinct("customer_id").alias("unique_customers")
)

# Derive Average Order Value (AOV) and Orders per Customer
df_kpis = df_monthly_base \
    .withColumn("average_order_value", F.round(F.col("total_revenue") / F.col("total_orders"), 2)) \
    .withColumn("orders_per_customer", F.round(F.col("total_orders") / F.col("unique_customers"), 2))

# Define window specification ordered chronologically across global aggregated metrics
# Note: Single partition is intended due to low-cardinality time-series grain (1 row/month)
window_spec = Window.orderBy("order_year_month")

# Suppress PySpark single-partition warning for aggregated time-series window
with warnings.catch_warnings():
    warnings.simplefilter("ignore")
    
    df_gold_monthly = df_kpis \
        .withColumn("prev_month_revenue", F.lag("total_revenue", 1).over(window_spec)) \
        .withColumn("prev_year_revenue", F.lag("total_revenue", 12).over(window_spec)) \
        .withColumn(
            "MoM_revenue_growth_pct",
            F.round(((F.col("total_revenue") - F.col("prev_month_revenue")) / F.col("prev_month_revenue")) * 100, 2)
        ) \
        .withColumn(
            "YoY_revenue_growth_pct",
            F.round(((F.col("total_revenue") - F.col("prev_year_revenue")) / F.col("prev_year_revenue")) * 100, 2)
        ) \
        .withColumn("pipeline_run_id", F.lit(pipeline_run_id)) \
        .withColumn("ingestion_timestamp_utc_gold", F.current_timestamp()) \
        .drop("prev_month_revenue", "prev_year_revenue")

# COMMAND ----------

# df_gold_monthly.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. WRITE TO GOLD LAYER (DELTA STORAGE & METASTORE)
# -------------------------------------------------------------------------
gold_path = "abfss://gold@adlsdentsudataengprod.dfs.core.windows.net/monthly_sales_summary/"
gold_table_name = "dentsu_case_study.gold.monthly_sales_summary"

(
    df_gold_monthly.write 
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("path", gold_path) 
    .saveAsTable(gold_table_name)
)

print("Successfully written gold_monthly_sales_summary")