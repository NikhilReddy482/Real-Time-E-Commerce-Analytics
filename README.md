# Real-Time E-Commerce Analytics Pipeline

An end-to-end data engineering and analytics project that simulates an e-commerce platform, streams events through Kafka, processes them with Spark Structured Streaming, stores raw data in HDFS-style lake zones, serves analytics tables in PostgreSQL, and exposes business-ready KPIs for dashboards.

## What This Project Shows

- Real-time ingestion with Apache Kafka
- Streaming ETL with PySpark and Spark Structured Streaming
- Hadoop/HDFS-style raw, cleaned, and curated data zones
- Dimensional analytics tables in PostgreSQL
- Analyst SQL for revenue, product, customer, inventory, and fraud insights
- Airflow-ready quality gates, fraud summary checks, and daily reporting
- Dashboard-ready metrics for Power BI, Tableau, Metabase, or Streamlit

## Architecture

```text
Python Event Generator
        |
        v
Apache Kafka Topics
  - user_clicks
  - cart_events
  - orders
  - payments
  - inventory_events
        |
        v
Spark Structured Streaming
        |
        +--> Raw Zone: HDFS /data/raw
        +--> Clean Zone: HDFS /data/clean
        +--> Curated Aggregates
        |
        v
PostgreSQL Analytics Mart
        |
        v
BI Dashboard / Analyst SQL
```

## Business Questions Answered

- What is today's revenue and order volume?
- Which categories and products generate the most revenue?
- Which cities and customer segments perform best?
- What is the payment failure rate?
- Which products are at risk of stockout?
- What is the cart abandonment trend?
- Which transactions look suspicious?
- What are the hourly traffic and conversion patterns?

## Tech Stack

| Layer | Tools |
| --- | --- |
| Streaming | Apache Kafka |
| Processing | Apache Spark, PySpark |
| Storage | Hadoop/HDFS-style lake paths, Parquet |
| Serving | PostgreSQL |
| Orchestration | Apache Airflow DAG |
| Analytics | SQL, BI dashboard metrics |
| Dashboard UI | Streamlit |
| Data Quality | SQL checks, Airflow quality gate |
| Risk Monitoring | Rule-based fraud alert stream |
| Packaging | Docker Compose |

## Project Structure

```text
.
|-- airflow/dags/ecommerce_daily_etl.py
|-- config/topics.json
|-- dashboard/dashboard_metrics.md
|-- dashboard/app.py
|-- docker-compose.yml
|-- requirements.txt
|-- sql/analyst_queries.sql
|-- sql/create_analytics_tables.sql
|-- sql/data_quality_checks.sql
|-- src/batch/daily_warehouse_job.py
|-- src/generator/ecommerce_event_generator.py
|-- src/quality/run_data_quality_checks.py
|-- src/streaming/spark_streaming_job.py
`-- src/utils/event_contracts.py
```

## Quick Start

1. Copy environment variables:

```powershell
Copy-Item .env.example .env
```

2. Start the platform:

```powershell
docker compose up -d postgres kafka namenode datanode spark-master spark-worker
```

3. Create analytics tables:

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/create_analytics_tables.sql
```

4. Start the event generator:

```powershell
docker compose up producer
```

5. Start the Spark streaming job:

```powershell
docker compose up spark-streaming
```

6. Run analyst queries:

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/analyst_queries.sql
```

7. Start the browser dashboard:

```powershell
docker compose up -d dashboard
```

Open:

```text
http://localhost:8501
```

See [docs/run_in_vscode.md](docs/run_in_vscode.md) for the full VS Code runbook.

## Resume Description

**Real-Time E-Commerce Analytics Pipeline using Kafka, Spark, Hadoop, and PostgreSQL**

Built a real-time data platform that streams simulated e-commerce events through Kafka, processes them with PySpark Structured Streaming, stores raw and transformed data in Hadoop/HDFS-style lake zones, and publishes analytics marts to PostgreSQL for BI dashboards. Designed SQL metrics for revenue, product performance, payment failures, cart behavior, inventory alerts, and fraud monitoring.

## Resume Bullet Points

- Built a real-time ETL pipeline processing e-commerce clickstream, cart, order, payment, and inventory events using Kafka and PySpark Structured Streaming.
- Designed raw, clean, and curated data zones using partitioned Parquet storage on HDFS-style paths.
- Created PostgreSQL analytics tables and SQL queries for revenue, conversion, product performance, payment failure rate, inventory alerts, and fraud detection.
- Implemented data quality checks for schema validation, invalid amounts, missing keys, late events, and duplicate transaction identifiers.
- Prepared dashboard-ready KPIs for Power BI/Tableau, including revenue trends, customer segments, category performance, and operational alerts.

## Suggested Dashboard Pages

- Executive Overview: revenue, orders, AOV, payment success rate
- Sales Performance: category, product, city, and hourly revenue
- Customer Analytics: new vs returning customers, segment value
- Operations: inventory stockout risk and delivery delay
- Risk Monitoring: failed payments and suspicious high-value orders

## Current Enhancements

- Data quality checks write pass/fail results to `data_quality_results`.
- Rule-based fraud detection writes suspicious payments to `fact_fraud_alerts`.
- The Streamlit dashboard includes filters, tabs, fraud monitoring, quality results, and CSV export.
- Airflow is optional and runs a quality gate before the daily mart build.

Run data quality checks manually:

```powershell
docker compose exec postgres psql -U ecommerce -d ecommerce_analytics -f /sql/data_quality_checks.sql
```

Start optional Airflow:

```powershell
docker compose --profile airflow up -d airflow
```

Airflow UI:

```text
http://localhost:8085
```

## Future Improvements

- Add dbt models for dimensional transformations
- Add Great Expectations or Soda checks
- Deploy to AWS using MSK, EMR/Glue, S3, Redshift, and Managed Airflow
- Add CDC-style source ingestion
- Add ML-based fraud scoring
