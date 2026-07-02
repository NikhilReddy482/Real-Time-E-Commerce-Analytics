from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st


st.set_page_config(
    page_title="E-Commerce Real-Time Analytics",
    page_icon="",
    layout="wide",
)


def connection_params() -> dict[str, str | int]:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "ecommerce_analytics"),
        "user": os.getenv("POSTGRES_USER", "ecommerce"),
        "password": os.getenv("POSTGRES_PASSWORD", "ecommerce"),
    }


@st.cache_resource
def ensure_schema() -> None:
    schema_path = Path(__file__).resolve().parents[1] / "sql" / "create_analytics_tables.sql"
    with psycopg2.connect(**connection_params()) as conn:
        with conn.cursor() as cur:
            cur.execute(schema_path.read_text(encoding="utf-8"))
        conn.commit()


@st.cache_data(ttl=10)
def query(sql: str) -> pd.DataFrame:
    with psycopg2.connect(**connection_params()) as conn:
        return pd.read_sql_query(sql, conn)


def format_inr(value: float | int | None) -> str:
    if value is None or pd.isna(value):
        return "Rs. 0"
    return f"Rs. {value:,.0f}"


def format_number(value: float | int | None) -> str:
    if value is None or pd.isna(value):
        return "0"
    return f"{value:,.0f}"


def options_from(series: pd.Series) -> list[str]:
    return sorted([str(value) for value in series.dropna().unique()])


def apply_multi_filter(df: pd.DataFrame, column: str, selected: list[str]) -> pd.DataFrame:
    if df.empty or not selected or column not in df.columns:
        return df
    return df[df[column].astype(str).isin(selected)]


@st.cache_data(ttl=10)
def load_revenue() -> pd.DataFrame:
    data = query(
        """
        SELECT
            metric_window_start,
            metric_window_end,
            order_hour,
            category,
            city,
            orders_count,
            units_sold,
            revenue,
            avg_order_value
        FROM fact_revenue_hourly
        ORDER BY metric_window_start;
        """
    )
    if not data.empty:
        data["metric_window_start"] = pd.to_datetime(data["metric_window_start"])
        data["metric_window_end"] = pd.to_datetime(data["metric_window_end"])
    return data


@st.cache_data(ttl=10)
def load_payments() -> pd.DataFrame:
    data = query(
        """
        SELECT
            metric_window_start,
            metric_window_end,
            payment_method,
            payment_status,
            payment_count,
            payment_amount,
            avg_risk_score
        FROM fact_payment_quality
        ORDER BY metric_window_start;
        """
    )
    if not data.empty:
        data["metric_window_start"] = pd.to_datetime(data["metric_window_start"])
        data["metric_window_end"] = pd.to_datetime(data["metric_window_end"])
    return data


@st.cache_data(ttl=10)
def load_inventory() -> pd.DataFrame:
    data = query(
        """
        SELECT
            event_time,
            product_id,
            product_name,
            category,
            warehouse_city,
            current_stock,
            stock_status
        FROM fact_low_stock_alerts
        ORDER BY event_time DESC;
        """
    )
    if not data.empty:
        data["event_time"] = pd.to_datetime(data["event_time"])
    return data


@st.cache_data(ttl=10)
def load_fraud() -> pd.DataFrame:
    data = query(
        """
        SELECT
            event_time,
            payment_id,
            order_id,
            customer_id,
            customer_segment,
            city,
            payment_method,
            payment_status,
            amount,
            risk_score,
            alert_reason
        FROM fact_fraud_alerts
        ORDER BY event_time DESC;
        """
    )
    if not data.empty:
        data["event_time"] = pd.to_datetime(data["event_time"])
    return data


ensure_schema()

revenue_raw = load_revenue()
payments_raw = load_payments()
inventory_raw = load_inventory()
fraud_raw = load_fraud()

st.title("Real-Time E-Commerce Analytics")
st.caption("Kafka -> Spark Structured Streaming -> HDFS/Parquet -> PostgreSQL -> Streamlit")

if revenue_raw.empty and payments_raw.empty and inventory_raw.empty and fraud_raw.empty:
    st.warning("No dashboard data yet. Start producer and spark-streaming, then refresh this page.")

latest_times = []
if not revenue_raw.empty:
    latest_times.append(revenue_raw["metric_window_start"].max())
if not payments_raw.empty:
    latest_times.append(payments_raw["metric_window_start"].max())
if not inventory_raw.empty:
    latest_times.append(inventory_raw["event_time"].max())
if not fraud_raw.empty:
    latest_times.append(fraud_raw["event_time"].max())

latest_event_time = max(latest_times) if latest_times else None
earliest_event_time = min(
    [
        value
        for value in [
            revenue_raw["metric_window_start"].min() if not revenue_raw.empty else None,
            payments_raw["metric_window_start"].min() if not payments_raw.empty else None,
            inventory_raw["event_time"].min() if not inventory_raw.empty else None,
            fraud_raw["event_time"].min() if not fraud_raw.empty else None,
        ]
        if value is not None
    ],
    default=None,
)

with st.sidebar:
    st.header("Filters")
    st.caption("Filters apply to charts and tables. Data refreshes every 10 seconds.")

    if st.button("Refresh now", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.divider()

    categories = options_from(
        pd.concat(
            [
                revenue_raw.get("category", pd.Series(dtype=str)),
                inventory_raw.get("category", pd.Series(dtype=str)),
            ],
            ignore_index=True,
        )
    )
    cities = options_from(revenue_raw.get("city", pd.Series(dtype=str)))
    payment_statuses = options_from(payments_raw.get("payment_status", pd.Series(dtype=str)))
    payment_methods = options_from(payments_raw.get("payment_method", pd.Series(dtype=str)))
    customer_segments = options_from(fraud_raw.get("customer_segment", pd.Series(dtype=str)))

    selected_categories = st.multiselect("Category", categories, default=categories)
    selected_cities = st.multiselect("City", cities, default=cities)
    selected_payment_statuses = st.multiselect("Payment status", payment_statuses, default=payment_statuses)
    selected_payment_methods = st.multiselect("Payment method", payment_methods, default=payment_methods)
    selected_customer_segments = st.multiselect("Fraud customer segment", customer_segments, default=customer_segments)
    min_risk_score = st.slider("Minimum fraud risk score", min_value=0, max_value=100, value=70)

    if earliest_event_time is not None and latest_event_time is not None:
        use_recent_only = st.toggle("Last 30 minutes only", value=False)
        if use_recent_only:
            start_time = latest_event_time - timedelta(minutes=30)
            end_time = latest_event_time
        elif earliest_event_time == latest_event_time:
            st.caption("Only one event timestamp is available, so the time filter is locked to that point.")
            start_time = earliest_event_time
            end_time = latest_event_time
        else:
            start_time, end_time = st.slider(
                "Time window",
                min_value=earliest_event_time.to_pydatetime(),
                max_value=latest_event_time.to_pydatetime(),
                value=(earliest_event_time.to_pydatetime(), latest_event_time.to_pydatetime()),
                format="HH:mm:ss",
            )
            start_time = pd.Timestamp(start_time)
            end_time = pd.Timestamp(end_time)
    else:
        start_time = None
        end_time = None

    st.divider()
    st.markdown("**Quick views**")
    show_failed_only = st.checkbox("Failed payments only", value=False)
    show_low_stock_only = st.checkbox("Low stock table only", value=True)


revenue = revenue_raw.copy()
payments = payments_raw.copy()
inventory = inventory_raw.copy()
fraud = fraud_raw.copy()

revenue = apply_multi_filter(revenue, "category", selected_categories)
revenue = apply_multi_filter(revenue, "city", selected_cities)
payments = apply_multi_filter(payments, "payment_status", selected_payment_statuses)
payments = apply_multi_filter(payments, "payment_method", selected_payment_methods)
inventory = apply_multi_filter(inventory, "category", selected_categories)
fraud = apply_multi_filter(fraud, "city", selected_cities)
fraud = apply_multi_filter(fraud, "payment_status", selected_payment_statuses)
fraud = apply_multi_filter(fraud, "payment_method", selected_payment_methods)
fraud = apply_multi_filter(fraud, "customer_segment", selected_customer_segments)

if start_time is not None and end_time is not None:
    if not revenue.empty:
        revenue = revenue[(revenue["metric_window_start"] >= start_time) & (revenue["metric_window_start"] <= end_time)]
    if not payments.empty:
        payments = payments[(payments["metric_window_start"] >= start_time) & (payments["metric_window_start"] <= end_time)]
    if not inventory.empty:
        inventory = inventory[(inventory["event_time"] >= start_time) & (inventory["event_time"] <= end_time)]
    if not fraud.empty:
        fraud = fraud[(fraud["event_time"] >= start_time) & (fraud["event_time"] <= end_time)]

if show_failed_only and not payments.empty:
    payments = payments[payments["payment_status"] == "failed"]

if show_low_stock_only and not inventory.empty:
    inventory = inventory[inventory["current_stock"] < 30]

if not fraud.empty:
    fraud = fraud[fraud["risk_score"] >= min_risk_score]

total_revenue = float(revenue["revenue"].sum()) if not revenue.empty else 0
total_orders = int(revenue["orders_count"].sum()) if not revenue.empty else 0
units_sold = int(revenue["units_sold"].sum()) if not revenue.empty else 0
avg_order_value = total_revenue / total_orders if total_orders else 0
total_payments = int(payments["payment_count"].sum()) if not payments.empty else 0
failed_payments = int(payments.loc[payments["payment_status"] == "failed", "payment_count"].sum()) if not payments.empty else 0
payment_failure_rate = (100 * failed_payments / total_payments) if total_payments else 0
fraud_alert_count = len(fraud)

metric_cols = st.columns(6)
metric_cols[0].metric("Revenue", format_inr(total_revenue))
metric_cols[1].metric("Orders", format_number(total_orders))
metric_cols[2].metric("Units Sold", format_number(units_sold))
metric_cols[3].metric("Avg Order Value", format_inr(avg_order_value))
metric_cols[4].metric("Payments", format_number(total_payments))
metric_cols[5].metric("Payment Failure", f"{payment_failure_rate:.2f}%")

fraud_cols = st.columns(3)
fraud_cols[0].metric("Fraud Alerts", format_number(fraud_alert_count))
fraud_cols[1].metric("Low Stock Alerts", format_number(len(inventory)))
fraud_cols[2].download_button(
    "Download Filtered Dashboard Data",
    data=pd.concat(
        [
            revenue.assign(source_table="fact_revenue_hourly"),
            payments.assign(source_table="fact_payment_quality"),
            inventory.assign(source_table="fact_low_stock_alerts"),
            fraud.assign(source_table="fact_fraud_alerts"),
        ],
        ignore_index=True,
        sort=False,
    ).to_csv(index=False),
    file_name="filtered_ecommerce_dashboard_data.csv",
    mime="text/csv",
    use_container_width=True,
)

latest_label = latest_event_time if latest_event_time is not None else "waiting for data"
st.caption(f"Latest processed event time: {latest_label} | Dashboard loaded: {datetime.now().strftime('%H:%M:%S')}")

overview_tab, sales_tab, payments_tab, fraud_tab, inventory_tab, quality_tab, raw_tab = st.tabs(
    ["Overview", "Sales", "Payments", "Fraud", "Inventory", "Quality", "Data Explorer"]
)

with overview_tab:
    left, right = st.columns((1.15, 1))

    with left:
        st.subheader("Revenue Trend")
        trend = (
            revenue.groupby("metric_window_start", as_index=False)
            .agg({"revenue": "sum", "orders_count": "sum"})
            .sort_values("metric_window_start")
            if not revenue.empty
            else pd.DataFrame()
        )
        if trend.empty:
            st.info("No revenue rows match the selected filters.")
        else:
            chart = (
                alt.Chart(trend)
                .mark_line(point=True)
                .encode(
                    x=alt.X("metric_window_start:T", title="Time"),
                    y=alt.Y("revenue:Q", title="Revenue"),
                    tooltip=["metric_window_start:T", "revenue:Q", "orders_count:Q"],
                )
                .properties(height=320)
            )
            st.altair_chart(chart, use_container_width=True)

    with right:
        st.subheader("Revenue by Category")
        sales_by_category = (
            revenue.groupby("category", as_index=False)
            .agg({"revenue": "sum", "orders_count": "sum", "units_sold": "sum"})
            .sort_values("revenue", ascending=False)
            if not revenue.empty
            else pd.DataFrame()
        )
        if sales_by_category.empty:
            st.info("No category rows match the selected filters.")
        else:
            chart = (
                alt.Chart(sales_by_category)
                .mark_bar()
                .encode(
                    x=alt.X("revenue:Q", title="Revenue"),
                    y=alt.Y("category:N", sort="-x", title="Category"),
                    color=alt.Color("category:N", legend=None),
                    tooltip=["category:N", "revenue:Q", "orders_count:Q", "units_sold:Q"],
                )
                .properties(height=320)
            )
            st.altair_chart(chart, use_container_width=True)

with sales_tab:
    st.subheader("Sales Performance")
    city_col, hour_col = st.columns(2)

    sales_by_city = (
        revenue.groupby("city", as_index=False)
        .agg({"revenue": "sum", "orders_count": "sum", "units_sold": "sum"})
        .sort_values("revenue", ascending=False)
        if not revenue.empty
        else pd.DataFrame()
    )

    sales_by_hour = (
        revenue.groupby("order_hour", as_index=False)
        .agg({"revenue": "sum", "orders_count": "sum"})
        .sort_values("order_hour")
        if not revenue.empty
        else pd.DataFrame()
    )

    with city_col:
        st.markdown("**Top Cities**")
        st.dataframe(sales_by_city, use_container_width=True, hide_index=True)

    with hour_col:
        st.markdown("**Hourly Pattern**")
        if sales_by_hour.empty:
            st.info("No hourly sales rows match the selected filters.")
        else:
            chart = (
                alt.Chart(sales_by_hour)
                .mark_bar()
                .encode(
                    x=alt.X("order_hour:O", title="Hour"),
                    y=alt.Y("revenue:Q", title="Revenue"),
                    tooltip=["order_hour:O", "revenue:Q", "orders_count:Q"],
                )
                .properties(height=300)
            )
            st.altair_chart(chart, use_container_width=True)

with payments_tab:
    st.subheader("Payment Analysis")
    payment_status = (
        payments.groupby("payment_status", as_index=False)
        .agg({"payment_count": "sum", "payment_amount": "sum"})
        .sort_values("payment_count", ascending=False)
        if not payments.empty
        else pd.DataFrame()
    )
    payment_method_risk = (
        payments.groupby(["payment_method", "payment_status"], as_index=False)
        .agg({"payment_count": "sum", "payment_amount": "sum", "avg_risk_score": "mean"})
        .sort_values("avg_risk_score", ascending=False)
        if not payments.empty
        else pd.DataFrame()
    )

    status_col, method_col = st.columns((0.9, 1.2))

    with status_col:
        st.markdown("**Payment Status Split**")
        if payment_status.empty:
            st.info("No payment rows match the selected filters.")
        else:
            chart = (
                alt.Chart(payment_status)
                .mark_arc(innerRadius=65)
                .encode(
                    theta=alt.Theta("payment_count:Q"),
                    color=alt.Color("payment_status:N"),
                    tooltip=["payment_status:N", "payment_count:Q", "payment_amount:Q"],
                )
                .properties(height=300)
            )
            st.altair_chart(chart, use_container_width=True)

    with method_col:
        st.markdown("**Method and Risk Score**")
        st.dataframe(payment_method_risk, use_container_width=True, hide_index=True)

with fraud_tab:
    st.subheader("Fraud and Risk Monitoring")
    if fraud.empty:
        st.success("No fraud alerts match the selected filters.")
    else:
        reason_summary = (
            fraud.groupby("alert_reason", as_index=False)
            .agg({"payment_id": "count", "amount": "sum", "risk_score": "mean"})
            .rename(columns={"payment_id": "alert_count", "risk_score": "avg_risk_score"})
            .sort_values("alert_count", ascending=False)
        )
        left, right = st.columns((0.9, 1.2))
        with left:
            chart = (
                alt.Chart(reason_summary)
                .mark_bar()
                .encode(
                    x=alt.X("alert_count:Q", title="Alerts"),
                    y=alt.Y("alert_reason:N", sort="-x", title="Reason"),
                    tooltip=["alert_reason:N", "alert_count:Q", "amount:Q", "avg_risk_score:Q"],
                )
                .properties(height=300)
            )
            st.altair_chart(chart, use_container_width=True)
        with right:
            st.dataframe(reason_summary, use_container_width=True, hide_index=True)

        st.markdown("**Recent alerts**")
        st.dataframe(fraud.sort_values("event_time", ascending=False), use_container_width=True, hide_index=True)

with inventory_tab:
    st.subheader("Inventory Alerts")
    if inventory.empty:
        st.success("No inventory alerts match the selected filters.")
    else:
        stock_by_category = (
            inventory.groupby("category", as_index=False)
            .agg({"product_id": "count", "current_stock": "min"})
            .rename(columns={"product_id": "alert_count", "current_stock": "lowest_stock"})
            .sort_values("alert_count", ascending=False)
        )
        chart = (
            alt.Chart(stock_by_category)
            .mark_bar()
            .encode(
                x=alt.X("alert_count:Q", title="Alerts"),
                y=alt.Y("category:N", sort="-x", title="Category"),
                tooltip=["category:N", "alert_count:Q", "lowest_stock:Q"],
            )
            .properties(height=260)
        )
        st.altair_chart(chart, use_container_width=True)
        st.dataframe(inventory, use_container_width=True, hide_index=True)

with quality_tab:
    st.subheader("Data Quality Results")
    quality = query(
        """
        SELECT check_time, check_name, status, checked_rows, failed_rows, details
        FROM data_quality_results
        ORDER BY check_time DESC
        LIMIT 100;
        """
    )
    if quality.empty:
        st.info("No quality checks have been run yet. Run the Airflow DAG or sql/data_quality_checks.sql.")
    else:
        status_summary = quality.groupby("status", as_index=False).agg({"check_name": "count"})
        chart = (
            alt.Chart(status_summary)
            .mark_bar()
            .encode(
                x=alt.X("status:N", title="Status"),
                y=alt.Y("check_name:Q", title="Checks"),
                color=alt.Color("status:N", legend=None),
                tooltip=["status:N", "check_name:Q"],
            )
            .properties(height=220)
        )
        st.altair_chart(chart, use_container_width=True)
        st.dataframe(quality, use_container_width=True, hide_index=True)

with raw_tab:
    st.subheader("Data Explorer")
    st.caption("Use this tab during interviews to prove that the charts come from queryable analytics tables.")
    table_choice = st.radio(
        "Table",
        ["Revenue metrics", "Payment metrics", "Inventory alerts", "Fraud alerts"],
        horizontal=True,
    )

    if table_choice == "Revenue metrics":
        st.dataframe(revenue.sort_values("metric_window_start", ascending=False), use_container_width=True, hide_index=True)
    elif table_choice == "Payment metrics":
        st.dataframe(payments.sort_values("metric_window_start", ascending=False), use_container_width=True, hide_index=True)
    elif table_choice == "Inventory alerts":
        st.dataframe(inventory.sort_values("event_time", ascending=False), use_container_width=True, hide_index=True)
    else:
        st.dataframe(fraud.sort_values("event_time", ascending=False), use_container_width=True, hide_index=True)
