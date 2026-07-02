-- 1. Revenue overview by category and city
SELECT
    category,
    city,
    SUM(orders_count) AS orders_count,
    SUM(units_sold) AS units_sold,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(AVG(avg_order_value), 2) AS avg_order_value
FROM fact_revenue_hourly
GROUP BY category, city
ORDER BY revenue DESC;

-- 2. Hourly sales pattern
SELECT
    order_hour,
    SUM(orders_count) AS orders_count,
    ROUND(SUM(revenue), 2) AS revenue
FROM fact_revenue_hourly
GROUP BY order_hour
ORDER BY order_hour;

-- 3. Payment success vs failure rate
SELECT
    payment_status,
    SUM(payment_count) AS payment_count,
    ROUND(SUM(payment_amount), 2) AS payment_amount,
    ROUND(100.0 * SUM(payment_count) / SUM(SUM(payment_count)) OVER (), 2) AS payment_rate_percent
FROM fact_payment_quality
GROUP BY payment_status
ORDER BY payment_count DESC;

-- 4. Payment method risk profile
SELECT
    payment_method,
    payment_status,
    SUM(payment_count) AS payment_count,
    ROUND(AVG(avg_risk_score), 2) AS avg_risk_score
FROM fact_payment_quality
GROUP BY payment_method, payment_status
ORDER BY avg_risk_score DESC;

-- 5. Low stock products requiring replenishment
SELECT
    product_id,
    product_name,
    category,
    warehouse_city,
    MIN(current_stock) AS lowest_observed_stock,
    COUNT(*) AS alert_count
FROM fact_low_stock_alerts
GROUP BY product_id, product_name, category, warehouse_city
ORDER BY lowest_observed_stock ASC, alert_count DESC;

-- 6. Fraud alert summary
SELECT
    alert_reason,
    COUNT(*) AS alert_count,
    ROUND(SUM(amount), 2) AS total_alert_amount,
    ROUND(AVG(risk_score), 2) AS avg_risk_score
FROM fact_fraud_alerts
GROUP BY alert_reason
ORDER BY alert_count DESC;

-- 7. Latest data quality check results
SELECT
    check_time,
    check_name,
    status,
    checked_rows,
    failed_rows,
    details
FROM data_quality_results
ORDER BY check_time DESC
LIMIT 20;
