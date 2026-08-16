-- Useful analytical views

CREATE OR REPLACE VIEW curated.v_daily_sales AS
SELECT 
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.total_amount) AS gmv,
    AVG(f.total_amount) AS avg_order_value
FROM curated.fact_orders f
JOIN curated.dim_date d ON f.order_date_sk = d.date_sk
GROUP BY d.full_date, d.year, d.month, d.month_name
ORDER BY d.full_date;

CREATE OR REPLACE VIEW curated.v_product_performance AS
SELECT 
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    SUM(i.quantity) AS units_sold,
    SUM(i.net_amount) AS revenue,
    SUM(i.discount_amount) AS total_discount
FROM curated.fact_order_items i
JOIN curated.dim_product p ON i.product_sk = p.product_sk
GROUP BY p.product_id, p.product_name, p.category, p.brand
ORDER BY revenue DESC;

CREATE OR REPLACE VIEW curated.v_customer_lifetime AS
SELECT 
    c.customer_id,
    c.full_name,
    c.city,
    c.state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.total_amount) AS lifetime_value,
    MIN(d.full_date) AS first_order_date,
    MAX(d.full_date) AS last_order_date
FROM curated.fact_orders f
JOIN curated.dim_customer c ON f.customer_sk = c.customer_sk
JOIN curated.dim_date d ON f.order_date_sk = d.date_sk
GROUP BY c.customer_id, c.full_name, c.city, c.state
ORDER BY lifetime_value DESC;
