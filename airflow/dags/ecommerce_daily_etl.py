from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def db_params() -> dict[str, str | int]:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "ecommerce_analytics"),
        "user": os.getenv("POSTGRES_USER", "ecommerce"),
        "password": os.getenv("POSTGRES_PASSWORD", "ecommerce"),
    }


def run_quality_gate(**context) -> None:
    import psycopg2

    checks = [
        (
            "revenue_non_negative",
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE revenue < 0 OR avg_order_value < 0)
            FROM fact_revenue_hourly;
            """,
            "Revenue and average order value must be non-negative.",
        ),
        (
            "payment_amount_non_negative",
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE payment_amount < 0)
            FROM fact_payment_quality;
            """,
            "Payment amount must be non-negative.",
        ),
        (
            "valid_payment_status",
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE payment_status NOT IN ('success', 'failed'))
            FROM fact_payment_quality;
            """,
            "Payment status must be success or failed.",
        ),
        (
            "fresh_revenue_data",
            """
            SELECT COUNT(*),
                   CASE WHEN COUNT(*) FILTER (WHERE metric_window_start >= NOW() - INTERVAL '24 hours') > 0
                        THEN 0 ELSE 1 END
            FROM fact_revenue_hourly;
            """,
            "At least one revenue row must exist in the last 24 hours.",
        ),
        (
            "risk_score_range",
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE avg_risk_score < 0 OR avg_risk_score > 100)
            FROM fact_payment_quality;
            """,
            "Average risk score must be between 0 and 100.",
        ),
    ]

    failures = []
    results = []

    with psycopg2.connect(**db_params()) as conn:
        with conn.cursor() as cur:
            for check_name, sql, details in checks:
                cur.execute(sql)
                checked_rows, failed_rows = cur.fetchone()
                status = "PASS" if failed_rows == 0 else "FAIL"
                cur.execute(
                    """
                    INSERT INTO data_quality_results
                        (check_name, status, checked_rows, failed_rows, details)
                    VALUES (%s, %s, %s, %s, %s);
                    """,
                    (check_name, status, checked_rows, failed_rows, details),
                )
                results.append(
                    {
                        "check_name": check_name,
                        "status": status,
                        "checked_rows": int(checked_rows or 0),
                        "failed_rows": int(failed_rows or 0),
                    }
                )
                if status == "FAIL":
                    failures.append(check_name)
        conn.commit()

    context["ti"].xcom_push(key="quality_results", value=results)
    if failures:
        raise RuntimeError(f"Data quality gate failed: {', '.join(failures)}")


def check_fraud_volume(**context) -> None:
    import psycopg2

    with psycopg2.connect(**db_params()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM fact_fraud_alerts
                WHERE event_time >= NOW() - INTERVAL '24 hours';
                """
            )
            fraud_alerts_24h = cur.fetchone()[0]
            cur.execute(
                """
                SELECT COALESCE(ROUND(AVG(risk_score), 2), 0)
                FROM fact_fraud_alerts
                WHERE event_time >= NOW() - INTERVAL '24 hours';
                """
            )
            avg_risk_score = cur.fetchone()[0]

    context["ti"].xcom_push(
        key="fraud_summary",
        value={"fraud_alerts_24h": int(fraud_alerts_24h), "avg_risk_score": float(avg_risk_score)},
    )


def log_completion(**context) -> None:
    ti = context["ti"]
    quality_results = ti.xcom_pull(task_ids="run_quality_gate", key="quality_results") or []
    fraud_summary = ti.xcom_pull(task_ids="check_fraud_volume", key="fraud_summary") or {}

    print("E-Commerce Daily ETL Run Report")
    print(f"Run date: {context['ds']}")
    print(f"Quality checks: {quality_results}")
    print(f"Fraud summary: {fraud_summary}")
    print("Pipeline completed. Review mart tables, quality results, and fraud alerts in the dashboard.")


with DAG(
    dag_id="ecommerce_daily_warehouse_etl",
    description="Quality gate, daily mart build, fraud summary, and completion report.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["ecommerce", "spark", "etl", "data-quality", "fraud"],
) as dag:
    quality_gate = PythonOperator(
        task_id="run_quality_gate",
        python_callable=run_quality_gate,
    )

    build_daily_marts = SparkSubmitOperator(
        task_id="build_daily_marts",
        application="/app/src/batch/daily_warehouse_job.py",
        conn_id="spark_default",
        packages="org.postgresql:postgresql:42.7.3",
        conf={"spark.sql.shuffle.partitions": "4"},
    )

    fraud_volume = PythonOperator(
        task_id="check_fraud_volume",
        python_callable=check_fraud_volume,
    )

    completion_report = PythonOperator(
        task_id="log_completion",
        python_callable=log_completion,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    quality_gate >> build_daily_marts >> fraud_volume >> completion_report
