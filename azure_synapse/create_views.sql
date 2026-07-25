USE gold_db;
GO

-- -------------------------------------------------------------------------
-- 1. VIEW: vw_gold_monthly_sales_summary
-- -------------------------------------------------------------------------
CREATE OR ALTER VIEW vw_gold_monthly_sales_summary AS
SELECT
    order_year_month,
    total_revenue,
    total_orders,
    total_units_sold,
    average_order_value,
    unique_customers,
    orders_per_customer,
    MoM_revenue_growth_pct,
    YoY_revenue_growth_pct,
    pipeline_run_id,
    gold_processing_time
FROM
    OPENROWSET(
        BULK 'monthly_sales_summary/*.parquet',
        DATA_SOURCE = 'adls_gold',
        FORMAT = 'PARQUET'
    ) AS r;
GO

-- -------------------------------------------------------------------------
-- 2. VIEW: vw_gold_product_performance
-- -------------------------------------------------------------------------
CREATE OR ALTER VIEW vw_gold_product_performance AS
SELECT
    sku,
    total_revenue,
    units_sold,
    total_profit,
    average_fulfillment_days,
    average_inventory,
    inventory_turnover_ratio,
    revenue_rank,
    pareto_80_20_flag,
    inventory_status_flag,
    pipeline_run_id,
    gold_processing_time
FROM
    OPENROWSET(
        BULK 'product_performance/*.parquet',
        DATA_SOURCE = 'adls_gold',
        FORMAT = 'PARQUET'
    ) AS r;
GO