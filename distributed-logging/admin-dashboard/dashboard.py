import streamlit as st
import pandas as pd
import boto3
import clickhouse_connect

st.set_page_config(page_title="Distributed Logging Admin (ClickHouse)", layout="wide")
st.title("📊 Distributed Logging Admin & Observability Portal (ClickHouse)")

@st.cache_resource
def get_ch():
    return clickhouse_connect.get_client(
        host="clickhouse",
        port=8123,
        username="default",
        password="clickhousepass",
        database="observability"
    )

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin"
)

tab1, tab2, tab3 = st.tabs([
    "🔍 Log Search & Tracing (ClickHouse)",
    "📈 Real-Time Materialized Metrics (ClickHouse)",
    "🗄️ Cold Archive (S3 Parquet)"
])

# --- TAB 1: SEARCH & CORRELATION TRACING ---
with tab1:
    st.subheader("Search & End-to-End Request Tracing")
    col1, col2, col3 = st.columns(3)
    with col1:
        corr_id = st.text_input("Filter by Correlation ID (Exact Trace)")
    with col2:
        service_filter = st.selectbox("Filter by Service", ["ALL", "auth-service", "payment-service"])
    with col3:
        level_filter = st.selectbox("Filter by Log Level", ["ALL", "INFO", "ERROR"])

    keyword = st.text_input("Keyword Search in Message (uses Token Bloom Filter)")

    conditions = ["1 = 1"]
    params = {}
    if corr_id:
        conditions.append("correlation_id = {corr_id:String}")
        params["corr_id"] = corr_id.strip()
    if service_filter != "ALL":
        conditions.append("service = {service:String}")
        params["service"] = service_filter
    if level_filter != "ALL":
        conditions.append("level = {level:String}")
        params["level"] = level_filter
    if keyword:
        conditions.append("hasToken(message, {kw:String}) OR positionCaseInsensitive(message, {kw:String}) > 0")
        params["kw"] = keyword.strip()

    where_clause = " AND ".join(conditions)
    query = f"""
        SELECT timestamp, correlation_id, service, level, status_code, latency_ms, message, user_password
        FROM observability.logs
        WHERE {where_clause}
        ORDER BY timestamp DESC
        LIMIT 100
    """

    try:
        ch = get_ch()
        df_logs = ch.query_df(query, parameters=params)
        st.metric("Matching Logs Returned (Top 100)", len(df_logs))
        if not df_logs.empty:
            st.dataframe(df_logs, use_container_width=True)
        else:
            st.info("No logs found matching current filters.")
    except Exception as e:
        st.warning(f"Waiting for ClickHouse logs... ({e})")

# --- TAB 2: MATERIALIZED VIEW METRICS ---
with tab2:
    st.subheader("Aggregated Service Metrics (ClickHouse Materialized View)")
    metrics_sql = """
        SELECT
            window_end,
            service,
            sum(total_logs) AS total_logs,
            sum(error_count) AS error_count,
            round(sum(error_count) / sum(total_logs), 4) AS error_rate,
            round(sum(total_latency_ms) / sum(total_logs), 2) AS avg_latency_ms
        FROM observability.service_metrics_mv
        GROUP BY window_end, service
        ORDER BY window_end DESC
        LIMIT 100
    """
    try:
        ch = get_ch()
        df_metrics = ch.query_df(metrics_sql)
        if not df_metrics.empty:
            latest_err = df_metrics.iloc[0]["error_rate"]
            if latest_err > 0.20:
                st.error(f"🚨 HIGH ERROR RATE ALERT: {df_metrics.iloc[0]['service']} hit {latest_err*100:.1f}% errors!")

            c1, c2 = st.columns(2)
            with c1:
                st.write("**Error Rate Over Time**")
                pivot_err = df_metrics.pivot_table(index="window_end", columns="service", values="error_rate")
                st.line_chart(pivot_err)
            with c2:
                st.write("**Average Latency (ms) Over Time**")
                pivot_lat = df_metrics.pivot_table(index="window_end", columns="service", values="avg_latency_ms")
                st.line_chart(pivot_lat)

            st.dataframe(df_metrics, use_container_width=True)
        else:
            st.info("No metrics aggregated yet. Send traffic to populate ClickHouse.")
    except Exception as e:
        st.error(f"ClickHouse query error: {e}")

# --- TAB 3: COLD STORAGE ARCHIVE ---
with tab3:
    st.subheader("S3 / MinIO Parquet Archive Batches")
    try:
        objs = s3.list_objects_v2(Bucket="logs-archive")
        if "Contents" in objs:
            archive_list = [{"Key": o["Key"], "Size (Bytes)": o["Size"], "LastModified": o["LastModified"]} for o in objs["Contents"]]
            st.dataframe(pd.DataFrame(archive_list), use_container_width=True)
        else:
            st.info("No Parquet batches archived yet (flushes every 25 logs).")
    except Exception as e:
        st.warning(f"S3 Bucket initializing: {e}")