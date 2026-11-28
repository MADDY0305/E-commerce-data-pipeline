-- =============================================================================
-- Business questions answered from the Gold layer (Databricks SQL)
-- Catalog: workspace · Schema: gold
-- =============================================================================

-- 1. Monthly delivered revenue and order count
--    Note: the latest month is partial; compare month-to-date, not full months.
SELECT d.year, d.month, d.month_name,
       COUNT(DISTINCT f.order_id)    AS orders,
       ROUND(SUM(f.gross_amount), 2) AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_date d ON d.date_key = f.date_key
WHERE f.order_status = 'delivered'
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- 2. Month-over-month growth (window function: LAG)
WITH monthly AS (
    SELECT d.year, d.month, SUM(f.gross_amount) AS revenue
    FROM workspace.gold.fact_sales f
    JOIN workspace.gold.dim_date d ON d.date_key = f.date_key
    WHERE f.order_status = 'delivered'
    GROUP BY d.year, d.month
)
SELECT year, month,
       ROUND(revenue, 2) AS revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year, month))
                   / LAG(revenue) OVER (ORDER BY year, month), 1) AS growth_pct
FROM monthly
ORDER BY year, month;

-- 3. Top 10 products by revenue, with return rate
SELECT p.product_name, p.category,
       SUM(f.quantity)               AS units_sold,
       ROUND(SUM(f.gross_amount), 2) AS revenue,
       ROUND(100.0 * SUM(CASE WHEN f.order_status = 'returned' THEN f.quantity ELSE 0 END)
                   / SUM(f.quantity), 1) AS return_rate_pct
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;

-- 4. Top 2 products per category (window function: ROW_NUMBER)
WITH ranked AS (
    SELECT p.category, p.product_name, SUM(f.gross_amount) AS revenue,
           ROW_NUMBER() OVER (PARTITION BY p.category ORDER BY SUM(f.gross_amount) DESC) AS rn
    FROM workspace.gold.fact_sales f
    JOIN workspace.gold.dim_product p ON p.product_key = f.product_key
    GROUP BY p.category, p.product_name
)
SELECT category, product_name, ROUND(revenue, 2) AS revenue
FROM ranked
WHERE rn <= 2
ORDER BY category, rn;

-- 5. Revenue by city, using the customer's city AT THE TIME OF THE ORDER (SCD 2)
SELECT c.city, ROUND(SUM(f.gross_amount), 2) AS revenue
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_customer c ON c.customer_key = f.customer_key
WHERE f.order_status = 'delivered'
GROUP BY c.city
ORDER BY revenue DESC;

-- 6. Lost orders (returned + cancelled) by payment method
SELECT payment_method,
       COUNT(DISTINCT order_id) AS orders,
       ROUND(100.0 * COUNT(DISTINCT CASE WHEN order_status IN ('returned', 'cancelled') THEN order_id END)
                   / COUNT(DISTINCT order_id), 1) AS lost_pct
FROM workspace.gold.fact_sales
GROUP BY payment_method
ORDER BY lost_pct DESC;

-- 7. Revenue share by department (percent of total)
SELECT p.department,
       ROUND(SUM(f.gross_amount), 2) AS revenue,
       ROUND(100.0 * SUM(f.gross_amount) / SUM(SUM(f.gross_amount)) OVER (), 1) AS pct_of_total
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_product p ON p.product_key = f.product_key
GROUP BY p.department;

-- 8. Size demand for clothing (helps the inventory team)
SELECT p.category, f.size, SUM(f.quantity) AS units
FROM workspace.gold.fact_sales f
JOIN workspace.gold.dim_product p ON p.product_key = f.product_key
WHERE f.size IN ('S', 'M', 'L', 'XL')
GROUP BY p.category, f.size
ORDER BY p.category, units DESC;

-- 9. Data quality: what got quarantined, and why
SELECT 'orders' AS source, _quarantine_reason, COUNT(*) AS rows
FROM workspace.silver.orders_quarantine GROUP BY _quarantine_reason
UNION ALL
SELECT 'order_items', _quarantine_reason, COUNT(*)
FROM workspace.silver.order_items_quarantine GROUP BY _quarantine_reason
ORDER BY source, rows DESC;
