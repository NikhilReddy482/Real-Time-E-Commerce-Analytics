CREATE TABLE IF NOT EXISTS fact_revenue_hourly (
    metric_window_start TIMESTAMP,
    metric_window_end TIMESTAMP,
    order_hour INTEGER,
    category VARCHAR(50),
    city VARCHAR(80),
    orders_count BIGINT,
    units_sold BIGINT,
    revenue NUMERIC(14, 2),
    avg_order_value NUMERIC(14, 2)
);

CREATE TABLE IF NOT EXISTS fact_payment_quality (
    metric_window_start TIMESTAMP,
    metric_window_end TIMESTAMP,
    payment_method VARCHAR(40),
    payment_status VARCHAR(30),
    payment_count BIGINT,
    payment_amount NUMERIC(14, 2),
    avg_risk_score NUMERIC(6, 2)
);

CREATE TABLE IF NOT EXISTS fact_low_stock_alerts (
    event_time TIMESTAMP,
    product_id VARCHAR(30),
    product_name VARCHAR(120),
    category VARCHAR(50),
    warehouse_city VARCHAR(80),
    current_stock INTEGER,
    stock_status VARCHAR(40)
);

CREATE TABLE IF NOT EXISTS fact_fraud_alerts (
    event_time TIMESTAMP,
    payment_id VARCHAR(40),
    order_id VARCHAR(40),
    customer_id VARCHAR(40),
    customer_segment VARCHAR(40),
    city VARCHAR(80),
    payment_method VARCHAR(40),
    payment_status VARCHAR(30),
    amount NUMERIC(14, 2),
    risk_score INTEGER,
    alert_reason VARCHAR(160)
);

CREATE TABLE IF NOT EXISTS data_quality_results (
    check_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    check_name VARCHAR(120),
    status VARCHAR(20),
    checked_rows BIGINT,
    failed_rows BIGINT,
    details TEXT
);

CREATE TABLE IF NOT EXISTS mart_daily_sales (
    sales_date DATE,
    category VARCHAR(50),
    city VARCHAR(80),
    orders_count BIGINT,
    units_sold BIGINT,
    revenue NUMERIC(14, 2),
    avg_order_value NUMERIC(14, 2)
);

CREATE TABLE IF NOT EXISTS mart_daily_payments (
    payment_date DATE,
    payment_status VARCHAR(30),
    payment_count BIGINT,
    payment_amount NUMERIC(14, 2)
);

CREATE TABLE IF NOT EXISTS mart_daily_cart (
    cart_date DATE,
    action VARCHAR(40),
    cart_events BIGINT,
    cart_value NUMERIC(14, 2)
);

CREATE INDEX IF NOT EXISTS idx_revenue_hourly_window
ON fact_revenue_hourly (metric_window_start, category, city);

CREATE INDEX IF NOT EXISTS idx_payment_quality_window
ON fact_payment_quality (metric_window_start, payment_status);

CREATE INDEX IF NOT EXISTS idx_low_stock_product
ON fact_low_stock_alerts (product_id, warehouse_city);

CREATE INDEX IF NOT EXISTS idx_fraud_alerts_time
ON fact_fraud_alerts (event_time, risk_score);

CREATE INDEX IF NOT EXISTS idx_quality_results_time
ON data_quality_results (check_time, status);

CREATE INDEX IF NOT EXISTS idx_mart_daily_sales_date
ON mart_daily_sales (sales_date, category);

CREATE INDEX IF NOT EXISTS idx_mart_daily_payments_date
ON mart_daily_payments (payment_date, payment_status);

CREATE INDEX IF NOT EXISTS idx_mart_daily_cart_date
ON mart_daily_cart (cart_date, action);
