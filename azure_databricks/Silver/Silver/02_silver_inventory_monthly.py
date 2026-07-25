# Databricks notebook source
from pyspark.sql.types import StringType, DoubleType, IntegerType
from pyspark.sql.functions import (
    col, row_number, when, lit, expr, avg, last, 
    current_timestamp, from_utc_timestamp, coalesce
)
from pyspark.sql.window import Window

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. PARAMETERS (Passed from ADF)
# -------------------------------------------------------------------------
dbutils.widgets.text("pipeline_run_id", "manual_run")
run_id = dbutils.widgets.get("pipeline_run_id")

silver_table_name = "dentsu_case_study.silver.inventory_monthly"

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. READ BRONZE & ENFORCE EXPLICIT TYPES IMMEDIATELY
# -------------------------------------------------------------------------
df_bronze_raw = spark.table("dentsu_case_study.bronze.inventory")

# Cast raw types before any derived calculations
df_casted = (
    df_bronze_raw
    .withColumn("sku", col("sku").cast(StringType()))
    .withColumn("inventory_quantity", col("inventory_quantity").cast(IntegerType()))
    .withColumn("cost_per_unit", col("cost_per_unit").cast(DoubleType()))
    .withColumn("inventory_year", col("year").cast(StringType()))
    .withColumn("inventory_month", col("month").cast(StringType()))
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. TRANSFORMATIONS & YEAR-MONTH PARSING
# -------------------------------------------------------------------------
df_transformed = (
    df_casted
    # Filter out missing essential keys
    .filter(col("sku").isNotNull())
    
    # Standardize Year-Month string format (e.g., '2026-07')
    .withColumn(
        "inventory_year_month", 
        expr("concat(inventory_year, '-', lpad(inventory_month, 2, '0'))")
    )
    .fillna({"inventory_quantity": 0, "cost_per_unit": 0.0})
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. MONTHLY PRODUCT AGGREGATION & DERIVED METRICS
# -------------------------------------------------------------------------
# Window to pick ending inventory based on latest ingestion timestamp within the month
ending_inventory_window = (
    Window.partitionBy("sku", "inventory_year_month")
    .orderBy(col("ingestion_timestamp_utc").desc())
)

df_with_ending = (
    df_transformed
    .withColumn("rn", row_number().over(ending_inventory_window))
    # Capture ending inventory quantity for the latest row of each product-month
    .withColumn("ending_inventory_qty", when(col("rn") == 1, col("inventory_quantity")))
)

# Aggregate metrics per product and month
df_aggregated = (
    df_with_ending
    .groupBy("sku", "inventory_year_month")
    .agg(
        avg("inventory_quantity").alias("average_inventory"),
        last("ending_inventory_qty", ignorenulls=True).alias("ending_inventory"),
        avg("cost_per_unit").alias("cost_per_unit")
    )
    # Calculate total inventory value: ending_inventory * cost_per_unit
    .withColumn("inventory_value", col("ending_inventory") * col("cost_per_unit"))
    
    # Flag Zero-Stock and High-Inventory Conditions
    .withColumn("is_zero_stock", when(col("ending_inventory") <= 0, True).otherwise(False))
    .withColumn("is_high_inventory", when(col("ending_inventory") > 1000, True).otherwise(False)) # Threshold adjustable
    
    # Audit Metadata (IST Timestamp + Pipeline Run ID)
    .withColumn("pipeline_run_id", lit(run_id))
    .withColumn("ingestion_timestamp_utc_silver", from_utc_timestamp(current_timestamp(), "Asia/Kolkata"))
    .drop("cost_per_unit")
)

# COMMAND ----------

# df_aggregated.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 5. WRITE TO SILVER LAYER (Full Refresh Strategy)
# -------------------------------------------------------------------------
print(f"Writing full refresh to Silver table: {silver_table_name}")

silver_path = "abfss://silver@adlsdentsudataengprod.dfs.core.windows.net/inventory_monthly/"

(
    df_aggregated.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("path", silver_path)
    .saveAsTable(silver_table_name)
)

print("Successfully executed silver_inventory_monthly.")