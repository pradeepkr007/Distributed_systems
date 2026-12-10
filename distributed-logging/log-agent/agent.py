import os
import glob
import json
import time
import socket
from kafka import KafkaProducer

KAFKA_BROKER = "kafka:29092"
TOPIC = "logs.raw"
LOG_DIR = "/var/log/app/*.log"

def get_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all"
            )
        except Exception as e:
            print(f"Waiting for Kafka: {e}")
            time.sleep(3)

def mask_pii(log_data: dict) -> dict:
    sensitive_keys = ["user_password", "password", "ssn", "credit_card"]
    for key in sensitive_keys:
        if key in log_data:
            log_data[key] = "***MASKED***"
    return log_data

def tail_logs():
    producer = get_producer()
    file_pointers = {}
    hostname = socket.gethostname()
    print(f"Log Agent started on node {hostname}, watching {LOG_DIR}...")

    while True:
        for filepath in glob.glob(LOG_DIR):
            if filepath not in file_pointers:
                f = open(filepath, "r")
                file_pointers[filepath] = f

            f = file_pointers[filepath]
            while True:
                line = f.readline()
                if not line:
                    break
                try:
                    log_record = json.loads(line.strip())
                    log_record = mask_pii(log_record)
                    log_record["agent_host"] = hostname
                    
                    # Partition by correlation_id so related logs stay ordered
                    key = log_record.get("correlation_id", "default").encode("utf-8")
                    producer.send(TOPIC, key=key, value=log_record)
                except json.JSONDecodeError:
                    print(f"Malformed log skipped: {line}")
        producer.flush()
        time.sleep(0.5)

if __name__ == "__main__":
    tail_logs()