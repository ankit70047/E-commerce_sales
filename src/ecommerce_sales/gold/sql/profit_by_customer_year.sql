SELECT
    customer_id,
    customer_name,
    year,
    ROUND(SUM(profit), 2) AS total_profit
FROM __CATALOG__.__GOLD_SCHEMA__.gold_sales_master
WHERE _run_id = __RUN_ID__
GROUP BY customer_id, customer_name, year
ORDER BY customer_id, year
