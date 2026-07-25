# Databricks notebook source
from pyspark.sql.types import StringType, DoubleType, IntegerType
from pyspark.sql.functions import (
    col, when, lit, expr, avg, round, 
    current_timestamp, from_utc_timestamp
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. PARAMETERS (Passed from ADF)
# -------------------------------------------------------------------------
dbutils.widgets.text("pipeline_run_id", "manual_run")
run_id = dbutils.widgets.get("pipeline_run_id")

silver_table_name = "dentsu_case_study.silver.fulfillment_monthly"

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. READ BRONZE & ENFORCE EXPLICIT TYPES IMMEDIATELY
# -------------------------------------------------------------------------
df_bronze_raw = spark.table("dentsu_case_study.bronze.fulfillment")

# Cast raw types right away before applying outlier handling or math
df_casted = (
    df_bronze_raw
    .withColumn("order_id", col("order_id").cast(StringType()))
    .withColumn("sku", col("sku").cast(StringType()))
    .withColumn("fulfillment_days", col("fulfillment_days").cast(IntegerType()))
    .withColumn("fulfillment_year", col("year").cast(StringType()))
    .withColumn("fulfillment_month", col("month").cast(StringType()))
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. TRANSFORMATIONS & OUTLIER HANDLING
# -------------------------------------------------------------------------
df_clean_fulfillment = (
    df_casted
    # Mandatory key filtering
    .filter(col("sku").isNotNull() & col("order_id").isNotNull())
    
    # Parse Year-Month string
    .withColumn(
        "fulfillment_year_month", 
        expr("concat(fulfillment_year, '-', lpad(fulfillment_month, 2, '0'))")
    )
    
    # Outlier handling: Filter negative days or extreme outliers (> 30 days)
    .filter((col("fulfillment_days") >= 0) & (col("fulfillment_days") <= 30))
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. PRODUCT-LEVEL AGGREGATION & CATEGORIZATION
# -------------------------------------------------------------------------
df_aggregated = (
    df_clean_fulfillment
    .groupBy("sku", "fulfillment_year_month")
    .agg(
        round(avg("fulfillment_days"), 2).alias("avg_fulfillment_days")
    )
    # Classification into fast / medium / slow fulfillment categories
    .withColumn(
        "fulfillment_category",
        when(col("avg_fulfillment_days") <= 3.0, "fast")
        .when((col("avg_fulfillment_days") > 3.0) & (col("avg_fulfillment_days") <= 7.0), "medium")
        .otherwise("slow")
    )
    
    # Audit Metadata (IST Timestamp + Pipeline Run ID)
    .withColumn("pipeline_run_id", lit(run_id))
    .withColumn("ingestion_timestamp_utc_silver", current_timestamp())
)

# COMMAND ----------

# df_aggregated.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 5. WRITE TO SILVER LAYER (Full Refresh Strategy)
# -------------------------------------------------------------------------
print(f"Writing full refresh to Silver table: {silver_table_name}")

silver_path = "abfss://silver@adlsdentsudataengprod.dfs.core.windows.net/fulfillment_monthly/"

(
    df_aggregated.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("path", silver_path)
    .saveAsTable(silver_table_name)
)

print("Successfully executed silver_fulfillment_monthly.")