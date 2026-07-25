# Databricks notebook source
from pyspark.sql.types import StringType, DoubleType
from pyspark.sql.functions import (
    col, row_number, when, lit, expr, to_date, 
    current_timestamp, from_utc_timestamp, max as _max
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. PARAMETERS (Passed from ADF)
# -------------------------------------------------------------------------
dbutils.widgets.text("year", "2026")
dbutils.widgets.text("month", "06")
dbutils.widgets.text("pipeline_run_id", "manual_run")

target_year = dbutils.widgets.get("year")
target_month = dbutils.widgets.get("month")
run_id = dbutils.widgets.get("pipeline_run_id")

silver_table_name = "dentsu_case_study.silver.orders_shipments_clean"

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. HIGH-WATERMARK DETERMINATION (Incremental Load Strategy)
# -------------------------------------------------------------------------
if spark.catalog.tableExists(silver_table_name):
    max_watermark = (
        spark.table(silver_table_name)
        .select(_max("ingestion_timestamp_utc_silver"))
        .collect()[0][0]
    )
    if max_watermark is None:
        max_watermark = "1970-01-01 00:00:00"
else:
    max_watermark = "1970-01-01 00:00:00"

print(f"Processing Silver Layer for Year: {target_year}, Month: {target_month}")
print(f"High-Watermark Timestamp: {max_watermark}")

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. READ BRONZE & FILTER INCREMENTAL BATCH
# -------------------------------------------------------------------------
# Read from Bronze table, prune by partition subfolder AND filter by watermark
df_bronze_incremental = (
    spark.table("dentsu_case_study.bronze.orders_and_shipments")
    .filter(
        (col("year") == target_year) & 
        (col("month") == target_month) & 
        (col("ingestion_timestamp_utc") > max_watermark)
    )
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. EXPLICIT SCHEMA CASTING (Before Any Transformations)
# -------------------------------------------------------------------------
df_casted = (
    df_bronze_incremental
    .withColumn("order_id", col("order_id").cast(StringType()))
    .withColumn("order_item_id", col("order_item_id").cast(StringType()))
    .withColumn("customer_id", col("customer_id").cast(StringType()))
    .withColumn("product_name", col("product_name").cast(StringType()))
    .withColumn("shipment_mode", col("shipment_mode").cast(StringType()))
    .withColumn("gross_sales", col("gross_sales").cast(DoubleType()))
    .withColumn("order_year", col("order_year").cast(StringType()))
    .withColumn("order_month", col("order_month").cast(StringType()))
    .withColumn("order_day", col("order_day").cast(StringType()))
    .withColumn("shipment_year", col("shipment_year").cast(StringType()))
    .withColumn("shipment_month", col("shipment_month").cast(StringType()))
    .withColumn("shipment_day", col("shipment_day").cast(StringType()))
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 5. TRANSFORMATIONS & BUSINESS RULES
# -------------------------------------------------------------------------
df_transformed = (
    df_casted
    # Rule 1: Mandatory Key Null Removal
    .filter(
        col("order_id").isNotNull() & 
        col("order_item_id").isNotNull() & 
        col("product_name").isNotNull()
    )
    
    # Rule 2: Handling Invalid Discounts (-, null, empty string -> 0.0)
    .withColumn(
        "clean_discount",
        when(col("discount_percentage").isin("-", "null", "", None), 0.0)
        .otherwise(col("discount_percentage"))
        .cast(DoubleType())
    )
    .fillna({"clean_discount": 0.0})
    
    # Rule 3: Derived Date Attributes
    .withColumn("order_date", to_date(expr("concat(order_year, '-', order_month, '-', order_day)"), "yyyy-MM-dd"))
    .withColumn("shipment_date", to_date(expr("concat(shipment_year, '-', shipment_month, '-', shipment_day)"), "yyyy-MM-dd"))
    
    # Rule 4: Business Calculations & Calendar Attributes
    .withColumn("order_year_month", expr("concat(order_year, '-', order_month)"))
    .withColumn("order_day_of_week", expr("date_format(order_date, 'E')"))
    .withColumn("shipment_actual_days", expr("datediff(shipment_date, order_date)"))
    .withColumn("net_sales", col("gross_sales") * (lit(1.0) - col("clean_discount")))
    
    # Rule 5: Audit Metadata (IST Timestamp + Pipeline Run ID)
    .withColumn("pipeline_run_id", lit(run_id))
    .withColumn("ingestion_timestamp_utc_silver", from_utc_timestamp(current_timestamp(), "Asia/Kolkata"))
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 6. COMPOSITE KEY DEDUPLICATION (order_id + order_item_id)
# -------------------------------------------------------------------------
dedup_window = Window.partitionBy("order_id", "order_item_id").orderBy(col("ingestion_timestamp_utc").desc())

df_deduped = (
    df_transformed
    .withColumn("rn", row_number().over(dedup_window))
    .filter(col("rn") == 1)
    .drop("rn", "discount_percentage", "clean_discount", "ingestion_timestamp_utc") # Drop temporary working columns
)

# COMMAND ----------

# df_deduped.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 7. UPSERT TO SILVER LAYER (Delta MERGE)
# -------------------------------------------------------------------------
silver_path = "abfss://silver@adlsdentsudataengprod.dfs.core.windows.net/orders_shipments_clean/"

if not spark.catalog.tableExists(silver_table_name):
    print(f"Creating new Silver table at path: {silver_path}")
    df_deduped.write \
        .format("delta") \
        .option("path", silver_path) \
        .saveAsTable(silver_table_name)
else:
    print(f"Merging incremental batch into: {silver_table_name}")
    delta_target = DeltaTable.forName(spark, silver_table_name)
    (
        delta_target.alias("target")
        .merge(
            df_deduped.alias("source"),
            "target.order_id = source.order_id AND target.order_item_id = source.order_item_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print("Successfully executed silver_orders_shipments_clean.")