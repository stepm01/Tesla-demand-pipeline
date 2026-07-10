-- Dimension: Stores
CREATE TABLE IF NOT EXISTS stores (
    store_id    UInt32,
    store_name  String,
    city        String,
    state       String,
    region      String
) ENGINE = MergeTree()
ORDER BY store_id;

-- Dimension: Products
CREATE TABLE IF NOT EXISTS products (
    product_id    UInt32,
    product_name  String,
    category      String,
    sub_category  String,
    unit_price    Float64
) ENGINE = MergeTree()
ORDER BY product_id;


CREATE TABLE IF NOT EXISTS daily_sales (
    sale_date     Date,
    store_id      UInt32,
    product_id    UInt32,
    units_sold    UInt32,
    revenue       Float64,
    discount      Float64,
    profit        Float64,
    order_id      String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(sale_date)
ORDER BY (store_id, sale_date, product_id)
SETTINGS index_granularity = 8192;

-- Materialized View: Weekly sales rollup by store and category
-- Pre-aggregates the most common reporting query
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_weekly_sales
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(week_start)
ORDER BY (store_id, category, week_start)
AS
SELECT
    toMonday(s.sale_date)                   AS week_start,
    s.store_id                              AS store_id,
    p.category                              AS category,
    sum(s.units_sold)                       AS total_units,
    sum(s.revenue)                          AS total_revenue,
    sum(s.profit)                           AS total_profit,
    count()                                 AS transaction_count
FROM daily_sales s
INNER JOIN products p ON s.product_id = p.product_id
GROUP BY week_start, s.store_id, p.category;

-- Materialized View: Monthly category performance
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_monthly_category
ENGINE = SummingMergeTree()
PARTITION BY year
ORDER BY (year, month, category)
AS
SELECT
    toYear(s.sale_date)                     AS year,
    toMonth(s.sale_date)                    AS month,
    p.category                              AS category,
    sum(s.units_sold)                       AS total_units,
    sum(s.revenue)                          AS total_revenue,
    sum(s.profit)                           AS total_profit,
    avg(s.discount)                         AS avg_discount
FROM daily_sales s
INNER JOIN products p ON s.product_id = p.product_id
GROUP BY year, month, p.category;

-- Data quality tracking table
-- Stores AI-generated quality reports
CREATE TABLE IF NOT EXISTS data_quality_reports (
    report_id       UUID DEFAULT generateUUIDv4(),
    run_date        DateTime DEFAULT now(),
    table_name      String,
    check_type      String,
    severity        String,
    description     String,
    recommended_fix String,
    raw_stats       String
) ENGINE = MergeTree()
ORDER BY (run_date, table_name);