-- Test Monthly Sales Summary View
SELECT * FROM vw_gold_monthly_sales_summary ORDER BY order_year_month DESC;

-- Test Product Performance View
SELECT * FROM vw_gold_product_performance ORDER BY revenue_rank ASC;