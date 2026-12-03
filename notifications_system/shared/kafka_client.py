import json
import logging
import time
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from shared import config

logger = logging.getLogger("shared.kafka")


def ensure_topics():
    for attempt in range(30):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                client_id="notif-topic-admin",
            )
            topics = [
                NewTopic(name=t, num_partitions=4, replication_factor=1)
                for t in config.ALL_TOPICS
            ]
            try:
                admin.create_topics(new_topics=topics, validate_only=False)
            except TopicAlreadyExistsError:
                pass
            admin.close()
            logger.info("Kafka topics verified: %s", config.ALL_TOPICS)
            return
        except Exception as exc:
            logger.warning("Waiting for Kafka (%s/30): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not connect to Kafka")


def create_producer() -> KafkaProducer:
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=5,
            )
        except Exception as exc:
            logger.warning("Waiting for Kafka Producer (%s/30): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not create KafkaProducer")


def create_consumer(topics: list[str], group_id: str) -> KafkaConsumer:
    for attempt in range(30):
        try:
            return KafkaConsumer(
                *topics,
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                max_poll_records=50,
            )
        except Exception as exc:
            logger.warning("Waiting for Kafka Consumer (%s/30): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not create KafkaConsumer")
