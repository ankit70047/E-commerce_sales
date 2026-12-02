SELECT
    year,
    ROUND(SUM(profit), 2) AS total_profit
FROM __CATALOG__.__GOLD_SCHEMA__.gold_sales_master
WHERE _run_id = __RUN_ID__
GROUP BY year
ORDER BY year
