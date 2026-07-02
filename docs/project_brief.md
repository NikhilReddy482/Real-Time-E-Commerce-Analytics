# Project Brief

## Title

Real-Time E-Commerce Analytics Pipeline using Kafka, Spark, Hadoop, and PostgreSQL

## Problem Statement

E-commerce companies generate continuous data from product views, cart activity, orders, payments, and inventory systems. Business teams need fresh, reliable metrics to track sales, payment failures, customer behavior, and stockout risk. This project builds a real-time data pipeline that turns raw operational events into analytics-ready tables and dashboard KPIs.

## Industry Relevance

This project mirrors common data platform work in retail, food delivery, fintech, and marketplace companies:

- Streaming clickstream and transaction events
- Real-time revenue and payment monitoring
- Inventory alerting
- Customer and product performance analytics
- Batch marts for daily business reporting
- Data quality checks before serving BI users

## Data Sources

The project uses a Python event generator to simulate realistic e-commerce events:

- User click events
- Cart events
- Order events
- Payment events
- Inventory events

Each event contains business fields such as customer segment, product category, city, payment method, order amount, stock level, and risk score.

## Pipeline Design

1. Python generates event data and publishes messages to Kafka topics.
2. Spark Structured Streaming consumes Kafka topics.
3. Spark validates and transforms the JSON events.
4. Raw and clean datasets are stored as partitioned Parquet files on HDFS-style paths.
5. Aggregated metrics are written to PostgreSQL analytics tables.
6. Analyst SQL and dashboard metrics are used for business reporting.

## Key KPIs

- Total revenue
- Order volume
- Average order value
- Revenue by category and city
- Hourly sales trend
- Payment success and failure rate
- Average payment risk score
- Low stock product alerts

## Data Quality Rules

- Reject events with missing event identifiers
- Reject orders with missing order IDs
- Reject payments with missing payment IDs
- Reject negative order and payment amounts
- Use event timestamps for time-windowed metrics
- Partition lake data by date and category where useful

## Interview Talking Points

- Why Kafka is used: to decouple producers and consumers and support real-time event ingestion.
- Why Spark Structured Streaming is used: to process high-volume streaming data with the same DataFrame API used for batch jobs.
- Why Parquet is used: it is columnar, compressed, and efficient for analytics.
- Why PostgreSQL is used: BI tools can easily query curated aggregate tables.
- Why the project has raw, clean, and curated zones: this follows lakehouse-style data engineering practices.
- How analyst value is shown: the project does not stop at ingestion; it produces business KPIs and SQL insights.

## Resume Summary

Built an end-to-end real-time e-commerce analytics pipeline using Kafka, PySpark Structured Streaming, HDFS-style Parquet storage, PostgreSQL, and SQL dashboards. The pipeline processes order, payment, cart, clickstream, and inventory events to generate sales, payment quality, inventory, and customer behavior insights.
