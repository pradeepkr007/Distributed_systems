import os

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "notifications")
POSTGRES_USER = os.getenv("POSTGRES_USER", "notif_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "notif_pass")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "notifications_analytics")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")

INGESTION_API_URL = os.getenv("INGESTION_API_URL", "http://ingestion-api:8000")
EMAIL_RECEIVER_URL = os.getenv("EMAIL_RECEIVER_URL", "http://email-receiver:8091")
SMS_RECEIVER_URL = os.getenv("SMS_RECEIVER_URL", "http://sms-receiver:8092")
INAPP_RECEIVER_URL = os.getenv("INAPP_RECEIVER_URL", "http://inapp-receiver:8093")

TOPIC_NOTIFICATION_CREATED = "notification-created"
TOPIC_DELIVERY_READY = "delivery-ready"
TOPIC_DELIVERY_RETRY = "delivery-retry"
TOPIC_DELIVERY_EVENTS = "delivery-events"
TOPIC_NOTIFICATION_READ = "notification-read"
TOPIC_DELIVERY_DLQ = "delivery-dlq"

ALL_TOPICS = [
    TOPIC_NOTIFICATION_CREATED,
    TOPIC_DELIVERY_READY,
    TOPIC_DELIVERY_RETRY,
    TOPIC_DELIVERY_EVENTS,
    TOPIC_NOTIFICATION_READ,
    TOPIC_DELIVERY_DLQ,
]

PRIORITY_MAP = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
PRIORITY_REVERSE = {0: "P0", 1: "P1", 2: "P2", 3: "P3"}
