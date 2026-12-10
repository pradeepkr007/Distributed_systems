# Distributed Logging System (Python, ClickHouse & Docker Microservices)

A containerized, microservice-based implementation of a **Distributed Logging System**. Each stage of the ingestion, buffering, stream processing, unified analytical/search storage, cold archival, visualization, and automated alerting pipeline runs as an isolated service.

---

distributed-logging/
├── docker-compose.yml
├── README.md
├── gateway/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
├── microservices/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── service.py
├── log-agent/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── agent.py
├── stream-processor/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── processor.py
├── admin-dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dashboard.py
└── client-generator/
    ├── Dockerfile
    ├── requirements.txt
    └── generator.py

## System Architecture

```text
+-------------------+       +-------------------+       +--------------------+

|  Client Generator | ----> |    API Gateway    | ----> |    Auth Service    |
+-------------------+       | (Correlation ID)  |       +--------------------+
                            +-------------------+                 |
                                                                  v
                                                        +--------------------+

                                                        |  Payment Service   |
                                                        +--------------------+
                                                                  |
                                                     (Writes local JSON logs)
                                                                  v
                                                        +--------------------+

                                                        |     Log Agent      |
                                                        | (Tail & Mask PII)  |
                                                        +--------------------+
                                                                  |
                                                            (Topic: logs.raw)
                                                                  v
                                                        +--------------------+

                                                        |    Apache Kafka    |
                                                        | (Durable Buffer)   |
                                                        +--------------------+
                                                                  |
                                                                  v
                                                        +--------------------+

                                                        |  Stream Processor  |
                                                        |  (Filter & Enrich) |
                                                        +--------------------+
                                                         /                  \
                                      (Hot Search &     /                    \ (Cold Parquet
                                        Metrics)       v                      v   Archive)
                                        +------------------------------+   +---------------+

                                        |          ClickHouse          |   |  MinIO (S3)   |
                                        | - logs (Bloom Filter Search) |   |  (Parquet)    |
                                        | - service_metrics_mv (TSDB)  |   +---------------+
                                        +------------------------------+           |

                                               |                |                  |
                                    (SQL Queries)         (Metrics & Alerts)       |

                                               |                v                  |
                                               |       +----------------+          |
                                               |       |    Grafana     |          |
                                               |       | (Provisioned)  |          |
                                               |       +----------------+          |
                                               |                |                  |
                                               |       (Webhook >20% Err)          |
                                               |                v                  |
                                               |       +----------------+          |
                                               |       |    Webhook     |          |
                                               |       |    Receiver    |          |
                                               |       +----------------+          |
                                               \                |                 /
                                                v               v                v
                                                +--------------------------------+

                                                |        Admin Dashboard         |
                                                |    (Search, Trace & S3 UI)     |
                                                +--------------------------------+
```

---

## Component Responsibilities (1 Service = 1 Function)

1. **`client-generator`**: Simulates external user traffic hitting the API Gateway.
2. **`api-gateway`**: Generates a unique `X-Correlation-ID` per request and forwards headers downstream.
3. **`auth-service` & `payment-service`**: Business microservices writing raw JSON logs (including `DEBUG` noise and sensitive fields) to local node storage (`/var/log/app/`).
4. **`log-agent`**: DaemonSet-style log collector that tails log files, masks sensitive PII (`user_password`), and publishes to Kafka.
5. **`kafka` & `zookeeper`**: Decouples log producers from consumers and buffers traffic spikes using `correlation_id` partitioning.
6. **`stream-processor`**: Real-time stream processor that drops `DEBUG` logs, enriches metadata (`region`, `status_class`), batch-inserts logs into ClickHouse, and writes Parquet batches to MinIO.
7. **`clickhouse`**: Unified columnar database replacing both Elasticsearch and TimescaleDB:
   - `observability.logs`: Uses Bloom Filter skip-indexes for fast `correlation_id` tracing and keyword search.
   - `observability.service_metrics_mv`: Materialized View that automatically computes 10-second tumbling window metrics upon log insertion.
8. **`minio`**: S3-compatible object storage for long-term Parquet cold storage.
9. **`admin-dashboard`**: Streamlit UI for querying logs, tracing requests via Correlation ID, viewing materialized metrics, and inspecting S3 Parquet archives.
10. **`grafana`**: Auto-provisioned visualization and alerting platform connected to ClickHouse (`grafana/provisioning/`).
11. **`webhook-receiver`**: Lightweight FastAPI service that receives and logs automated Grafana webhook alerts when a service's error rate exceeds `20%`.

---

## Build and Run Instructions

### Prerequisites
- Docker Engine (`20.10+`)
- Docker Compose (`v2.0+`)
- At least **2GB–4GB RAM** allocated to Docker

### 1. Start the Entire Stack
```bash
docker-compose up --build -d
```

### 2. Verify All Containers are Healthy
```bash
docker-compose ps
```
Wait ~20–30 seconds for Kafka, ClickHouse, and Grafana plugin initialization to complete.

### 3. Access Interfaces
- **Admin Monitoring & Log Query Dashboard (Streamlit):** [http://localhost:8501](http://localhost:8501)
- **Grafana Metrics & Alerting UI:** [http://localhost:3000](http://localhost:3000) *(Auto-logged in as Admin, or use `admin` / `admin`)*
  - **Dashboard:** *Dashboards → Observability → Distributed Logging - ClickHouse Observability*
  - **Alert Rules:** *Alerting → Alert rules → Observability → ServiceHealthAlerts*
- **MinIO S3 Object Browser:** [http://localhost:9001](http://localhost:9001) *(User: `minioadmin` / Pass: `minioadmin`)*
- **ClickHouse HTTP Interface:** `http://localhost:8123` *(User: `default` / Pass: `clickhousepass`)*
- **API Gateway Endpoint:** `POST http://localhost:8000/order`

### 4. Manually Trigger a Traced Request
```bash
curl -X POST http://localhost:8000/order \
  -H "Content-Type: application/json" \
  -d '{"user": "test_admin", "amount": 99.99}'
```
Copy the returned `correlation_id` and paste it into the **Admin Dashboard** (`http://localhost:8501`) to trace every microservice hop for that exact request.

---

## Debugging Guide for System Components

### 1. Check Traffic Generation & API Gateway
Verify requests are entering the system and receiving Correlation IDs:
```bash
docker-compose logs -f client-generator api-gateway
```

### 2. Inspect Raw Node Logs Before Ingestion
Verify microservices are writing to the shared node volume and inspect raw unmasked logs:
```bash
docker-compose exec auth-service tail -n 10 /var/log/app/auth-service.log
docker-compose exec payment-service tail -n 10 /var/log/app/payment-service.log
```

### 3. Debug Log Agent & Kafka Buffering
Confirm the Log Agent is reading files and Kafka is storing masked messages in `logs.raw`:
```bash
# Check agent status
docker-compose logs -f log-agent

# Consume messages directly from Kafka topic
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic logs.raw \
  --from-beginning \
  --max-messages 5
```
*Verify that `user_password` appears as `***MASKED***` in Kafka.*

### 4. Debug Stream Processor
Verify filtering (`DEBUG` logs dropped), ClickHouse batch inserts, and S3 Parquet uploads:
```bash
docker-compose logs -f stream-processor
```

### 5. Query ClickHouse Directly (Logs & Materialized View)
Connect via the ClickHouse CLI client inside the container:
```bash
# Check raw logs table
docker-compose exec clickhouse clickhouse-client --password clickhousepass \
-q "SELECT timestamp, service, level, correlation_id, message FROM observability.logs ORDER BY timestamp DESC LIMIT 5;"
```


# Check real-time 10s tumbling window metrics from the Materialized View
```bash
docker-compose exec clickhouse clickhouse-client --password clickhousepass \ 
-q "SELECT window_end, service, sum(total_logs) AS logs, sum(error_count) AS errors, round(sum(error_count)/sum(total_logs), 3) AS err_rate FROM observability.service_metrics_mv GROUP BY window_end, service ORDER BY window_end DESC LIMIT 10;"
```

### 6. Debug Grafana Provisioning & Webhook Alerts

* Verify Grafana installed the ClickHouse plugin and loaded provisioning files:
```bash
 docker-compose logs grafana | grep -i -E "clickhouse|provisioning|alerting|error"   
```
* Watch live webhook alerts fire when error rate spikes above 20%:
```bash
docker-compose logs -f webhook-receiver
```
* Test the webhook receiver endpoint manually:
```bash
curl -X POST http://localhost:8080/alert \
 -H "Content-Type: application/json" \
 -d '{"status": "firing", "alerts": [{"labels": {"alertname": "ManualTest", "service": "payment-service", "severity": "critical"}, "annotations": {"summary": "Test alert"}}]}'   
```
### 7. Tear Down & Clean Volumes
```bash
docker-compose down -v
```