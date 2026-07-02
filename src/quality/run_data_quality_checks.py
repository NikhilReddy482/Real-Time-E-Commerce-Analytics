from __future__ import annotations

import os
from pathlib import Path

import psycopg2


CHECK_SQL = Path(__file__).resolve().parents[2] / "sql" / "data_quality_checks.sql"


def connection_params() -> dict[str, str | int]:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "ecommerce_analytics"),
        "user": os.getenv("POSTGRES_USER", "ecommerce"),
        "password": os.getenv("POSTGRES_PASSWORD", "ecommerce"),
    }


def main() -> None:
    sql = CHECK_SQL.read_text(encoding="utf-8")
    with psycopg2.connect(**connection_params()) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cur.execute(
                """
                SELECT check_name, status, checked_rows, failed_rows, details
                FROM data_quality_results
                WHERE check_time >= NOW() - INTERVAL '2 minutes'
                ORDER BY check_time DESC, check_name;
                """
            )
            results = cur.fetchall()
        conn.commit()

    failed = [row for row in results if row[1] == "FAIL"]
    for check_name, status, checked_rows, failed_rows, details in results:
        print(f"{status}: {check_name} checked={checked_rows} failed={failed_rows} - {details}")

    if failed:
        failed_names = ", ".join(row[0] for row in failed)
        raise RuntimeError(f"Data quality checks failed: {failed_names}")


if __name__ == "__main__":
    main()
