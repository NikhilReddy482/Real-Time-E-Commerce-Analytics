# Dashboard Metrics

Use these fields to build a Power BI, Tableau, Metabase, or Looker Studio dashboard from PostgreSQL.

## Executive Overview

- Total Revenue: `SUM(fact_revenue_hourly.revenue)`
- Total Orders: `SUM(fact_revenue_hourly.orders_count)`
- Units Sold: `SUM(fact_revenue_hourly.units_sold)`
- Average Order Value: `SUM(revenue) / NULLIF(SUM(orders_count), 0)`
- Payment Failure Rate: failed payments divided by all payments

## Sales Performance

Recommended visuals:

- Line chart: revenue by `metric_window_start`
- Bar chart: revenue by `category`
- Bar chart: revenue by `city`
- Heatmap: revenue by `order_hour` and `category`
- Table: category, city, orders, revenue, AOV

## Payment Quality

Recommended visuals:

- Donut chart: payment status distribution
- Bar chart: payment failures by method
- KPI card: average risk score
- Table: payment method, status, amount, risk score

## Inventory Operations

Recommended visuals:

- Table: product, warehouse city, current stock
- Bar chart: low stock alert count by category
- KPI card: number of products below stock threshold

## Suggested Dashboard Filters

- Date/time window
- Category
- City
- Payment method
- Payment status
- Warehouse city
