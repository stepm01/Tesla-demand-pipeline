SELECT
    store_id,
    toMonday(sale_date) AS week,
    sum(units_sold) AS weekly_units,
    sum(revenue) AS weekly_revenue,
    lagInFrame(sum(revenue), 1) OVER (
        PARTITION BY store_id ORDER BY toMonday(sale_date)
    ) AS prev_week_revenue,
    round(
        (sum(revenue) - lagInFrame(sum(revenue), 1) OVER (
            PARTITION BY store_id ORDER BY toMonday(sale_date)
        )) / lagInFrame(sum(revenue), 1) OVER (
            PARTITION BY store_id ORDER BY toMonday(sale_date)
        ) * 100, 2
    ) AS wow_growth_pct
FROM daily_sales
GROUP BY store_id, week
ORDER BY store_id, week;


SELECT
    category,
    month,
    round(avg(total_revenue), 2) AS avg_monthly_revenue,
    round(avg(total_units), 0) AS avg_monthly_units,
    round(avg(avg_discount) * 100, 1) AS avg_discount_pct
FROM mv_monthly_category
GROUP BY category, month
ORDER BY category, month;

SELECT
    st.region,
    p.product_name,
    p.category,
    sum(s.units_sold) AS total_units,
    round(sum(s.revenue), 2) AS total_revenue,
    round(sum(s.units_sold) / uniqExact(s.sale_date), 2) AS units_per_day,
    row_number() OVER (PARTITION BY st.region ORDER BY sum(s.units_sold) DESC) AS rank
FROM daily_sales s
INNER JOIN stores st ON s.store_id = st.store_id
INNER JOIN products p ON s.product_id = p.product_id
GROUP BY st.region, p.product_name, p.category
QUALIFY rank <= 5
ORDER BY st.region, rank;


SELECT
    toMonth(sale_date) AS month,
    toYear(sale_date) AS year,
    sum(revenue) AS total_revenue,
    sum(units_sold) AS total_units,
    count(DISTINCT store_id) AS active_stores,
    round(sum(revenue) / count(DISTINCT store_id), 2) AS revenue_per_store
FROM daily_sales
WHERE toYear(sale_date) IN (2023, 2024)
GROUP BY month, year
ORDER BY month, year;


WITH daily_store_activity AS (
    SELECT
        store_id,
        sale_date,
        leadInFrame(sale_date, 1) OVER (
            PARTITION BY store_id ORDER BY sale_date
        ) AS next_sale_date
    FROM (
        SELECT DISTINCT store_id, sale_date
        FROM daily_sales
    )
)
SELECT
    store_id,
    sale_date AS gap_start,
    next_sale_date AS gap_end,
    dateDiff('day', sale_date, next_sale_date) AS gap_days
FROM daily_store_activity
WHERE dateDiff('day', sale_date, next_sale_date) > 7
ORDER BY gap_days DESC
LIMIT 20;

SELECT
    store_id,
    sum(revenue) AS june_2024_revenue
FROM daily_sales
WHERE sale_date >= '2024-06-01' AND sale_date < '2024-07-01'
GROUP BY store_id
ORDER BY june_2024_revenue DESC;
