from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    expr,
    from_json,
    hour,
    to_date,
    to_timestamp,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RAW_PATH = os.getenv("HDFS_RAW_PATH", "hdfs://namenode:9000/data/raw/ecommerce")
CLEAN_PATH = os.getenv("HDFS_CLEAN_PATH", "hdfs://namenode:9000/data/clean/ecommerce")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "ecommerce_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "ecommerce")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ecommerce")
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("ecommerce-streaming-analytics")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.schemaInference", "false")
        .getOrCreate()
    )


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_value", "timestamp AS kafka_ts")
    )


def parse_events(df: DataFrame, schema: StructType) -> DataFrame:
    return (
        df.select(from_json(col("json_value"), schema).alias("event"), "kafka_ts")
        .select("event.*", "kafka_ts")
        .withColumn("event_time", to_timestamp(col("event_ts")))
        .withColumn("event_date", to_date(col("event_time")))
        .withColumn("processed_at", current_timestamp())
    )


def write_parquet_stream(df: DataFrame, path: str, checkpoint: str, partition_cols: list[str]):
    return (
        df.writeStream.format("parquet")
        .option("path", path)
        .option("checkpointLocation", checkpoint)
        .partitionBy(*partition_cols)
        .outputMode("append")
        .start()
    )


def write_postgres_batch(df: DataFrame, epoch_id: int, table: str) -> None:
    if df.rdd.isEmpty():
        return

    (
        df.write.format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", table)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


def write_order_metrics_batch(df: DataFrame, epoch_id: int) -> None:
    if df.rdd.isEmpty():
        return

    metrics = (
        df.filter(col("order_status") != "cancelled")
        .withColumn("metric_window_start", expr("date_trunc('minute', event_time)"))
        .withColumn("metric_window_end", expr("metric_window_start + INTERVAL 1 MINUTE"))
        .withColumn("order_hour", hour(col("metric_window_start")))
        .groupBy("metric_window_start", "metric_window_end", "order_hour", "category", "city")
        .agg(
            expr("count(*) AS orders_count"),
            expr("sum(quantity) AS units_sold"),
            expr("round(sum(net_amount), 2) AS revenue"),
            expr("round(avg(net_amount), 2) AS avg_order_value"),
        )
    )
    write_postgres_batch(metrics, epoch_id, "fact_revenue_hourly")


def write_payment_metrics_batch(df: DataFrame, epoch_id: int) -> None:
    if df.rdd.isEmpty():
        return

    metrics = (
        df.withColumn("metric_window_start", expr("date_trunc('minute', event_time)"))
        .withColumn("metric_window_end", expr("metric_window_start + INTERVAL 1 MINUTE"))
        .groupBy("metric_window_start", "metric_window_end", "payment_method", "payment_status")
        .agg(
            expr("count(*) AS payment_count"),
            expr("round(sum(amount), 2) AS payment_amount"),
            expr("round(avg(risk_score), 2) AS avg_risk_score"),
        )
    )
    write_postgres_batch(metrics, epoch_id, "fact_payment_quality")


ORDER_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("customer_id", StringType()),
        StructField("customer_name", StringType()),
        StructField("customer_segment", StringType()),
        StructField("city", StringType()),
        StructField("order_id", StringType()),
        StructField("product_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("quantity", IntegerType()),
        StructField("gross_amount", DoubleType()),
        StructField("discount_percent", IntegerType()),
        StructField("net_amount", DoubleType()),
        StructField("order_status", StringType()),
    ]
)

PAYMENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("customer_id", StringType()),
        StructField("customer_name", StringType()),
        StructField("customer_segment", StringType()),
        StructField("city", StringType()),
        StructField("payment_id", StringType()),
        StructField("order_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("payment_method", StringType()),
        StructField("payment_status", StringType()),
        StructField("failure_reason", StringType()),
        StructField("risk_score", IntegerType()),
    ]
)

INVENTORY_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("product_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("warehouse_city", StringType()),
        StructField("stock_change", IntegerType()),
        StructField("current_stock", IntegerType()),
        StructField("stock_status", StringType()),
    ]
)

CART_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("customer_id", StringType()),
        StructField("customer_name", StringType()),
        StructField("customer_segment", StringType()),
        StructField("city", StringType()),
        StructField("session_id", StringType()),
        StructField("product_id", StringType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("quantity", IntegerType()),
        StructField("cart_value", DoubleType()),
        StructField("action", StringType()),
    ]
)


def main() -> None:
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    orders = parse_events(read_topic(spark, "orders"), ORDER_SCHEMA).filter(
        col("event_id").isNotNull() & col("order_id").isNotNull() & (col("net_amount") >= 0)
    )
    payments = parse_events(read_topic(spark, "payments"), PAYMENT_SCHEMA).filter(
        col("event_id").isNotNull() & col("payment_id").isNotNull() & (col("amount") >= 0)
    )
    inventory = parse_events(read_topic(spark, "inventory_events"), INVENTORY_SCHEMA).filter(col("product_id").isNotNull())
    cart = parse_events(read_topic(spark, "cart_events"), CART_SCHEMA).filter(col("session_id").isNotNull())

    streams = [
        write_parquet_stream(orders, f"{RAW_PATH}/orders", f"{RAW_PATH}/_checkpoints/orders_v4", ["event_date", "category"]),
        write_parquet_stream(payments, f"{RAW_PATH}/payments", f"{RAW_PATH}/_checkpoints/payments_v4", ["event_date"]),
        write_parquet_stream(inventory, f"{RAW_PATH}/inventory", f"{RAW_PATH}/_checkpoints/inventory_v4", ["event_date"]),
        write_parquet_stream(cart, f"{RAW_PATH}/cart", f"{RAW_PATH}/_checkpoints/cart_v4", ["event_date", "category"]),
    ]

    low_stock = (
        inventory.filter(col("current_stock") < 30)
        .select(
            "event_time",
            "product_id",
            "product_name",
            "category",
            "warehouse_city",
            "current_stock",
            "stock_status",
        )
    )

    fraud_alerts = (
        payments.filter(
            (col("risk_score") >= 80)
            | ((col("amount") >= 18000) & (col("customer_segment") == "new"))
            | ((col("payment_status") == "failed") & (col("risk_score") >= 65))
        )
        .withColumn(
            "alert_reason",
            expr(
                """
                CASE
                    WHEN risk_score >= 80 THEN 'high risk score'
                    WHEN amount >= 18000 AND customer_segment = 'new' THEN 'high value new customer payment'
                    WHEN payment_status = 'failed' AND risk_score >= 65 THEN 'failed payment with elevated risk'
                    ELSE 'risk rule match'
                END
                """
            ),
        )
        .select(
            "event_time",
            "payment_id",
            "order_id",
            "customer_id",
            "customer_segment",
            "city",
            "payment_method",
            "payment_status",
            "amount",
            "risk_score",
            "alert_reason",
        )
    )

    streams.extend(
        [
            orders.writeStream.foreachBatch(write_order_metrics_batch)
            .option("checkpointLocation", f"{CLEAN_PATH}/_checkpoints/fact_revenue_hourly_v4")
            .outputMode("append")
            .start(),
            payments.writeStream.foreachBatch(write_payment_metrics_batch)
            .option("checkpointLocation", f"{CLEAN_PATH}/_checkpoints/fact_payment_quality_v4")
            .outputMode("append")
            .start(),
            low_stock.writeStream.foreachBatch(lambda df, epoch_id: write_postgres_batch(df, epoch_id, "fact_low_stock_alerts"))
            .option("checkpointLocation", f"{CLEAN_PATH}/_checkpoints/fact_low_stock_alerts_v2")
            .outputMode("append")
            .start(),
            fraud_alerts.writeStream.foreachBatch(lambda df, epoch_id: write_postgres_batch(df, epoch_id, "fact_fraud_alerts"))
            .option("checkpointLocation", f"{CLEAN_PATH}/_checkpoints/fact_fraud_alerts_v2")
            .outputMode("append")
            .start(),
        ]
    )

    for stream in streams:
        stream.awaitTermination()


if __name__ == "__main__":
    main()
