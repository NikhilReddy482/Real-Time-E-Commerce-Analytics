from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct, expr, sum as spark_sum, to_date


RAW_PATH = os.getenv("HDFS_RAW_PATH", "hdfs://namenode:9000/data/raw/ecommerce")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "ecommerce_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "ecommerce")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ecommerce")
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def main() -> None:
    spark = SparkSession.builder.appName("ecommerce-daily-warehouse-job").getOrCreate()

    orders = spark.read.parquet(f"{RAW_PATH}/orders")
    payments = spark.read.parquet(f"{RAW_PATH}/payments")
    cart = spark.read.parquet(f"{RAW_PATH}/cart")

    daily_sales = (
        orders.filter(col("order_status") != "cancelled")
        .groupBy(to_date("event_time").alias("sales_date"), "category", "city")
        .agg(
            countDistinct("order_id").alias("orders_count"),
            spark_sum("quantity").alias("units_sold"),
            expr("round(sum(net_amount), 2)").alias("revenue"),
            expr("round(avg(net_amount), 2)").alias("avg_order_value"),
        )
    )

    daily_payments = (
        payments.groupBy(to_date("event_time").alias("payment_date"), "payment_status")
        .agg(
            expr("count(*) AS payment_count"),
            expr("round(sum(amount), 2) AS payment_amount"),
        )
    )

    daily_cart = (
        cart.groupBy(to_date("event_time").alias("cart_date"), "action")
        .agg(
            expr("count(*) AS cart_events"),
            expr("round(sum(cart_value), 2) AS cart_value"),
        )
    )

    for dataframe, table in [
        (daily_sales, "mart_daily_sales"),
        (daily_payments, "mart_daily_payments"),
        (daily_cart, "mart_daily_cart"),
    ]:
        (
            dataframe.write.format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", table)
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .mode("overwrite")
            .save()
        )

    spark.stop()


if __name__ == "__main__":
    main()
