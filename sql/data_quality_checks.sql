INSERT INTO data_quality_results (check_name, status, checked_rows, failed_rows, details)
SELECT
    'revenue_non_negative',
    CASE WHEN COUNT(*) FILTER (WHERE revenue < 0 OR avg_order_value < 0) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*),
    COUNT(*) FILTER (WHERE revenue < 0 OR avg_order_value < 0),
    'Revenue and average order value must be non-negative.'
FROM fact_revenue_hourly;

INSERT INTO data_quality_results (check_name, status, checked_rows, failed_rows, details)
SELECT
    'payment_amount_non_negative',
    CASE WHEN COUNT(*) FILTER (WHERE payment_amount < 0) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*),
    COUNT(*) FILTER (WHERE payment_amount < 0),
    'Payment amount must be non-negative.'
FROM fact_payment_quality;

INSERT INTO data_quality_results (check_name, status, checked_rows, failed_rows, details)
SELECT
    'valid_payment_status',
    CASE WHEN COUNT(*) FILTER (WHERE payment_status NOT IN ('success', 'failed')) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*),
    COUNT(*) FILTER (WHERE payment_status NOT IN ('success', 'failed')),
    'Payment status must be success or failed.'
FROM fact_payment_quality;

INSERT INTO data_quality_results (check_name, status, checked_rows, failed_rows, details)
SELECT
    'fresh_revenue_data',
    CASE WHEN COUNT(*) FILTER (WHERE metric_window_start >= NOW() - INTERVAL '24 hours') > 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*),
    CASE WHEN COUNT(*) FILTER (WHERE metric_window_start >= NOW() - INTERVAL '24 hours') > 0 THEN 0 ELSE 1 END,
    'At least one revenue row should exist in the last 24 hours.'
FROM fact_revenue_hourly;

INSERT INTO data_quality_results (check_name, status, checked_rows, failed_rows, details)
SELECT
    'risk_score_range',
    CASE WHEN COUNT(*) FILTER (WHERE avg_risk_score < 0 OR avg_risk_score > 100) = 0 THEN 'PASS' ELSE 'FAIL' END,
    COUNT(*),
    COUNT(*) FILTER (WHERE avg_risk_score < 0 OR avg_risk_score > 100),
    'Average risk score must be between 0 and 100.'
FROM fact_payment_quality;
