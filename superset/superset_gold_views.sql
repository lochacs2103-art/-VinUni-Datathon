CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE VIEW gold.vw_daily_sales AS
SELECT
    date_key,
    revenue,
    cogs,
    gross_profit,
    gross_margin
FROM gold.fact_sales_daily;

CREATE OR REPLACE VIEW gold.vw_product_performance AS
SELECT
    p.category,
    p.segment,
    p.size,
    p.color,
    SUM(f.quantity) AS total_quantity,
    SUM(f.net_sales) AS total_net_sales,
    SUM(f.gross_sales) AS total_gross_sales,
    SUM(f.discount_amount) AS total_discount
FROM gold.fact_order_items f
LEFT JOIN gold.dim_product p
    ON f.product_id = p.product_id
GROUP BY
    p.category,
    p.segment,
    p.size,
    p.color;

CREATE OR REPLACE VIEW gold.vw_return_by_product AS
SELECT
    p.category,
    p.segment,
    p.size,
    r.return_reason,
    SUM(r.return_quantity) AS total_return_quantity,
    SUM(r.refund_amount) AS total_refund_amount
FROM gold.fact_returns r
LEFT JOIN gold.dim_product p
    ON r.product_id = p.product_id
GROUP BY
    p.category,
    p.segment,
    p.size,
    r.return_reason;

CREATE OR REPLACE VIEW gold.vw_web_traffic_daily AS
SELECT
    date_key,
    traffic_source,
    sessions,
    unique_visitors,
    page_views,
    bounce_rate,
    avg_session_duration_sec
FROM gold.fact_web_traffic_daily;

CREATE OR REPLACE VIEW gold.vw_inventory_monthly AS
SELECT
    i.snapshot_date_key,
    p.category,
    p.segment,
    SUM(i.stock_on_hand) AS stock_on_hand,
    SUM(i.units_received) AS units_received,
    SUM(i.units_sold) AS units_sold,
    AVG(i.fill_rate) AS avg_fill_rate,
    AVG(i.sell_through_rate) AS avg_sell_through_rate,
    SUM(i.stockout_days) AS stockout_days
FROM gold.fact_inventory_monthly i
LEFT JOIN gold.dim_product p
    ON i.product_id = p.product_id
GROUP BY
    i.snapshot_date_key,
    p.category,
    p.segment;
