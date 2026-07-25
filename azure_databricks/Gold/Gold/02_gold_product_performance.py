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

print(f"Processing gold_product_performance | Pipeline Run ID: {pipeline_run_id}")

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. READ SILVER SOURCE DATASETS
# -------------------------------------------------------------------------
# Read required datasets from Silver Managed Tables
df_orders = spark.read.table("dentsu_case_study.silver.orders_shipments_clean")
df_inventory = spark.read.table("dentsu_case_study.silver.inventory_monthly")
df_fulfillment = spark.read.table("dentsu_case_study.silver.fulfillment_monthly")

# COMMAND ----------

# df_orders.display()
# df_inventory.display()
# df_fulfillment.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. AGGREGATIONS AT PRODUCT GRAIN
# -------------------------------------------------------------------------
# Aggregate sales and volume from orders
df_prod_orders = df_orders.groupBy("sku").agg(
    F.sum("net_sales").alias("total_revenue"),
    F.count("order_item_id").alias("units_sold")
)

# Aggregate average stock levels from inventory
df_prod_inv = df_inventory.groupBy("sku").agg(
    F.avg("ending_inventory").alias("average_inventory")
)

# Aggregate average fulfillment turnaround from fulfillment
df_prod_ful = df_fulfillment.groupBy("sku").agg(
    F.avg("avg_fulfillment_days").alias("average_fulfillment_days")
)

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. JOIN & DERIVED METRIC CALCULATIONS
# -------------------------------------------------------------------------
# Join aggregated product metrics across domain tables
df_joined = df_prod_orders \
    .join(df_prod_inv, on="sku", how="left") \
    .join(df_prod_ful, on="sku", how="left")

# Replace NULL inventory/fulfillment values with 0/defaults for clean math
df_metrics = df_joined \
    .withColumn("average_inventory", F.coalesce(F.col("average_inventory"), F.lit(0))) \
    .withColumn("average_fulfillment_days", F.coalesce(F.col("average_fulfillment_days"), F.lit(0))) \
    .withColumn("total_profit", F.round(F.col("total_revenue") * 0.25, 2)) \
    .withColumn("average_fulfillment_days", F.round(F.col("average_fulfillment_days"), 1)) \
    .withColumn("average_inventory", F.round(F.col("average_inventory"), 0)) \
    .withColumn(
        "inventory_turnover_ratio",
        F.when(F.col("average_inventory") > 0, F.round(F.col("units_sold") / F.col("average_inventory"), 2)).otherwise(0)
    )

# COMMAND ----------

# -------------------------------------------------------------------------
# 5. RANKING & PARETO (80/20) ANALYSIS
# -------------------------------------------------------------------------
# Window specs for dense ranking and cumulative revenue percentage
window_rank = Window.orderBy(F.desc("total_revenue"))
window_cumulative = Window.orderBy(F.desc("total_revenue")).rowsBetween(Window.unboundedPreceding, Window.currentRow)

# Extract global total revenue for relative percentage calculations
total_global_revenue = df_metrics.select(F.sum("total_revenue")).collect()[0][0]

df_pareto = df_metrics \
    .withColumn("revenue_rank", F.dense_rank().over(window_rank)) \
    .withColumn("running_total_revenue", F.sum("total_revenue").over(window_cumulative)) \
    .withColumn("cumulative_revenue_pct", (F.col("running_total_revenue") / total_global_revenue) * 100) \
    .withColumn("pareto_80_20_flag", F.when(F.col("cumulative_revenue_pct") <= 80, True).otherwise(False)) \
    .withColumn(
        "inventory_status_flag",
        F.when((F.col("inventory_turnover_ratio") < 1.0) & (F.col("average_inventory") > 100), "Overstocked / Slow Moving")
         .when(F.col("inventory_turnover_ratio") > 5.0, "Fast Moving")
         .otherwise("Healthy")
    ) \
    .withColumn("pipeline_run_id", F.lit(pipeline_run_id)) \
    .withColumn("ingestion_timestamp_utc_gold", F.current_timestamp()) \
    .drop("running_total_revenue", "cumulative_revenue_pct")

# COMMAND ----------

# df_pareto.display()

# COMMAND ----------

# -------------------------------------------------------------------------
# 6. WRITE TO GOLD LAYER (DELTA STORAGE & METASTORE)
# -------------------------------------------------------------------------
gold_path = "abfss://gold@adlsdentsudataengprod.dfs.core.windows.net/product_performance/"
gold_table = "dentsu_case_study.gold.product_performance"

(
    df_pareto.write 
        .format("delta") 
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("path", gold_path) 
        .saveAsTable(gold_table)
)

print("Successfully written gold_product_performance")