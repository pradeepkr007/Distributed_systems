import io
import json
import time
from datetime import datetime, timezone
import pandas as pd
import boto3
import clickhouse_connect
from kafka import KafkaConsumer

KAFKA_BROKER = "kafka:29092"
CH_HOST = "clickhouse"

# Initialize S3 Client
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin"
)

def get_ch_client():
    while True:
        try:
            return clickhouse_connect.get_client(
                host=CH_HOST,
                port=8123,
                username="default",
                password="clickhousepass",
                database="observability"
            )
        except Exception as e:
            print(f"Waiting for ClickHouse: {e}")
            time.sleep(3)

def setup_s3():
    try:
        s3.create_bucket(Bucket="logs-archive")
    except Exception:
        pass

def enrich_log(log: dict) -> dict:
    status = int(log.get("status_code", 200))
    log["status_code"] = status
    log["status_class"] = f"{str(status)[0]}xx"
    log["region"] = "ap-south-1"
    log["environment"] = "production"
    # Parse ISO string to Python datetime for ClickHouse DateTime64
    ts_str = log.get("timestamp", datetime.now(timezone.utc).isoformat())
    log["timestamp"] = datetime.fromisoformat(ts_str)
    return log

def flush_to_clickhouse(ch_client, batch: list):
    if not batch:
        return
    columns = [
        "timestamp", "service", "level", "correlation_id",
        "status_code", "status_class", "latency_ms", "message",
        "user_password", "region", "environment", "agent_host"
    ]
    rows = [
        [
            item["timestamp"], item.get("service", ""), item.get("level", "INFO"),
            item.get("correlation_id", ""), item["status_code"], item["status_class"],
            int(item.get("latency_ms", 0)), item.get("message", ""),
            item.get("user_password", ""), item["region"], item["environment"],
            item.get("agent_host", "")
        ]
        for item in batch
    ]
    ch_client.insert("logs", rows, column_names=columns)
    print(f"[StreamProcessor] Inserted {len(batch)} logs into ClickHouse.")

def flush_parquet_to_s3(archive_buffer: list):
    if not archive_buffer:
        return
    df = pd.DataFrame(archive_buffer)
    df["timestamp"] = df["timestamp"].astype(str)
    parquet_buffer = io.BytesIO()
    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    parquet_buffer.seek(0)

    key = f"year={datetime.utcnow().year}/month={datetime.utcnow().month}/logs_{int(time.time())}.parquet"
    s3.put_object(Bucket="logs-archive", Key=key, Body=parquet_buffer.getvalue())
    print(f"[StreamProcessor] Archived {len(archive_buffer)} logs to S3: {key}")

def run():
    setup_s3()
    ch_client = get_ch_client()
    consumer = KafkaConsumer(
        "logs.raw",
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        group_id="clickhouse-processor-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    ch_batch = []
    archive_buffer = []
    last_flush = time.time()

    print("Stream Processor started. Routing Kafka -> ClickHouse & MinIO...")
    for msg in consumer:
        raw_log = msg.value

        # 1. Filtering: Drop noisy DEBUG logs
        if raw_log.get("level") == "DEBUG":
            continue

        # 2. Enrichment
        enriched = enrich_log(raw_log)
        ch_batch.append(enriched)
        archive_buffer.append(enriched)

        # 3. Batch flush to ClickHouse every 10 logs or 2 seconds
        if len(ch_batch) >= 10 or (time.time() - last_flush >= 2.0):
            flush_to_clickhouse(ch_client, ch_batch)
            ch_batch.clear()
            last_flush = time.time()

        # 4. Batch flush every 25 logs to S3 as Parquet
        if len(archive_buffer) >= 25:
            flush_parquet_to_s3(archive_buffer)
            archive_buffer.clear()

if __name__ == "__main__":
    run()