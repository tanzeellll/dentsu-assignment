# Databricks notebook source
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql.functions import (
    col, count, countDistinct, sum as _sum, avg, min as _min, max as _max, 
    round, when, lit, current_timestamp, from_utc_timestamp
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. PARAMETERS (Passed from ADF)
# -------------------------------------------------------------------------
dbutils.widgets.text("pipeline_run_id", "manual_run")
run_id = dbutils.widgets.get("pipeline_run_id")

silver_table_name = "dentsu_case_study.silver.customer_metrics"

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. READ CLEANED SILVER ORDERS TABLE
# -------------------------------------------------------------------------
# Reads directly from the cleaned orders table produced in Script 1
df_orders = spark.table("dentsu_case_study.silver.orders_shipments_clean")

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. CUSTOMER-LEVEL AGGREGATION & METRICS
# -------------------------------------------------------------------------
df_customer_aggregated = (
    df_orders
    .filter(col("customer_id").isNotNull())
    .groupBy("customer_id")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        count("order_item_id").alias("total_units_purchased"),
        round(_sum("net_sales"), 2).alias("total_revenue"),
        _min("order_date").alias("first_order_date"),
        _max("order_date").alias("last_order_date")
    )
    # Derived Metrics: AOV & Customer Lifetime Value
    .withColumn("average_order_value", round(col("total_revenue") / col("total_orders"), 2))
    .withColumn("customer_lifetime_value", col("total_revenue"))
    
    # Customer Segmentation Rules
    .withColumn(
        "customer_segment",
        when(col("customer_lifetime_value") > 20000.0, "VIP")
        .when((col("customer_lifetime_value") >= 10000.0) & (col("customer_lifetime_value") <= 2000.0), "Regular")
        .otherwise("New")
    )
    
    # Audit Metadata (IST Timestamp + Pipeline Run ID)
    .withColumn("pipeline_run_id", lit(run_id))
    .withColumn("ingestion_timestamp_utc_silver", current_timestamp())
)

# COMMAND ----------

# df_customer_aggregated.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. WRITE TO SILVER LAYER (Full Refresh Strategy)
# -------------------------------------------------------------------------
print(f"Writing full refresh to Silver table: {silver_table_name}")

silver_path = "abfss://silver@adlsdentsudataengprod.dfs.core.windows.net/customer_metrics/"

(
    df_customer_aggregated.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("path", silver_path)
    .saveAsTable(silver_table_name)
)

print("Successfully executed silver_customer_metrics.")