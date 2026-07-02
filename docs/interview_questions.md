# Interview Questions

## Architecture

**Why did you choose Kafka?**

Kafka handles continuous event ingestion and allows multiple downstream consumers to read the same event stream independently.

**Why did you use Spark Structured Streaming instead of only Python scripts?**

Spark can process large datasets in a distributed way and supports streaming transformations, aggregations, watermarking, and Parquet output.

**Why store data in both HDFS-style storage and PostgreSQL?**

HDFS-style storage keeps detailed historical data cheaply in raw and clean zones. PostgreSQL serves smaller curated aggregates for dashboard queries.

## Data Engineering

**What is the difference between raw, clean, and curated data?**

Raw data keeps the original event records. Clean data applies validation and standardization. Curated data contains business-ready aggregates and marts.

**How did you handle bad data?**

The Spark job filters records with missing IDs, missing transaction keys, and invalid negative amounts before writing analytics outputs.

**How would you scale this project?**

Increase Kafka partitions, add Spark workers, partition Parquet files by event date and category, and move storage/serving layers to cloud systems such as S3 and Redshift/BigQuery/Snowflake.

## Analytics

**Which business metrics does the project produce?**

Revenue, order count, units sold, average order value, payment failure rate, risk score trends, and low-stock alerts.

**How does this project show data analyst skills?**

It includes SQL queries and dashboard-ready KPIs that answer business questions about sales, product performance, payment reliability, and inventory operations.

## Improvements

**What would you add next?**

Airflow scheduling, dbt models, automated data quality checks, cloud deployment, CI tests, and a Power BI dashboard connected to PostgreSQL.
