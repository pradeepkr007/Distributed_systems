# Scalable Multi-Channel Notification System (Docker + Python + ClickHouse)

A runnable, multi-container Python implementation of the **Principal Engineer Notification System Design**, built to run on **MacBook (Apple Silicon `arm64` & Intel `amd64`)** and pushable to **Docker Hub** via `docker buildx`.

---

## 1. Architecture & Container Map

| Container | Port | Responsibility |
| --- | --- | --- |
| **`admin-portal`** | **8080** | Web UI to send individual/multicast notifications, launch/pause/cancel bulk campaigns, and manage users & DND schedules. |
| **`monitoring-dashboard`** | **8085** | Live observability UI querying **ClickHouse**, **PostgreSQL**, and **Redis** (queue depths, circuit breakers, delivery/read rates, failed recipients, event stream). |
| **`ingestion-api`** | **8000** | FastAPI control plane (`202 Accepted` ingestion, transactional outbox writes, preferences/DND with optimistic locking, delivery/read acks, provider webhooks). |
| **`outbox-evaluator`** | — | Polls `outbox_events` (`FOR UPDATE SKIP LOCKED`), publishes to Kafka, expands recipients, evaluates preferences & timezone-aware DND, and enqueues deterministic `UUIDv5` delivery jobs into Redis priority queues. |
| **`delivery-worker`** | — | Weighted fair priority scheduler (`P0` 50%, `P1` 25%, `P2` 15%, `P3` 10%), lease-based claiming, preference revalidation, expiry sweeper, circuit breaker, exponential backoff + jitter retries, and `ModalityRouter`. |
| **`analytics-consumer`** | — | Consumes `delivery-events` from Kafka, deduplicates via `processed_events`, and writes to ClickHouse `delivery_events` and `campaign_metrics`. |
| **`email-receiver`** | **8091** | Simulated Email provider (SendGrid/SES) with web inbox, idempotency-key deduplication, auto/manual delivery webhooks, and failure injection (`503`, `429`, timeout). |
| **`sms-receiver`** | **8092** | Simulated SMS gateway (Twilio) with web inbox, webhook simulator, and failure injection. |
| **`inapp-receiver`** | **8093** | Simulated User Mobile/Web App backed by `inapp_inbox` in PostgreSQL, with **Mark READ** acknowledgements. |
| **`postgres`** | 5432 | Authoritative operational store (`notifications`, `outbox_events`, `deliveries`, `delivery_attempts`, `user_preferences`, `user_dnd_schedule`, `campaigns`, `inapp_inbox`). |
| **`kafka`** | 9092 | Single-broker Apache Kafka (KRaft mode, no Zookeeper) for durable event streaming. |
| **`redis`** | 6379 | Priority scheduling sorted sets (`sched:P0`..`P3`), preference cache, and provider circuit breaker state. |
| **`clickhouse`** | 8123 / 9000 | Full ClickHouse analytical database (`notifications_analytics.delivery_events` & `campaign_metrics`). |

---

## 2. Pre-Seeded Users

PostgreSQL initializes with **8 realistic users** in tenant `tenant-101`:

| User ID | Name | Timezone | Behavior / Purpose |
| --- | --- | --- | --- |
| `user-5001` | Aarav Sharma | `Asia/Kolkata` | `ORDER_UPDATE` -> Email + In-App (SMS disabled); DND `22:00–08:00` IST |
| `user-5002` | Maya Lin | `America/Los_Angeles` | All modalities enabled across all categories |
| `user-5003` | Liam OConnor | `Europe/London` | Marketing disabled; Weekday DND `23:00–07:00` GMT/BST |
| `user-5004` | Sofia Martinez | `America/New_York` | VIP segment; Marketing via Email + In-App |
| `user-5005` | Kenji Takahashi | `Asia/Tokyo` | VIP segment; SMS enabled only for `SECURITY` |
| `user-5006` | Priya Patel | `Asia/Kolkata` | Marketing via In-App only |
| `user-5007` | Noah Brooks | `America/Chicago` | **No phone number** — demonstrates `SUPPRESSED (CONTACT_UNAVAILABLE)` on SMS |
| `user-5008` | Elena Rostova | `Europe/Berlin` | **Invalid email & phone** — demonstrates permanent `FAILED` validation & DLQ |

---

## 3. Running Locally on MacBook

### Prerequisites
1. **Docker Desktop for Mac** installed and running.
2. Allocate at least **6 GB RAM** (8 GB recommended) in *Docker Desktop → Settings → Resources* so ClickHouse, Kafka, PostgreSQL, and all Python services run comfortably.
3. Ensure ports `5432, 6379, 8000, 8080, 8085, 8091, 8092, 8093, 8123, 9000, 9092` are free.

### Start All Containers
```bash
cp .env.example .env
docker compose up -d --build
```

Check that all 13 containers are healthy/running:
```bash
docker compose ps
```

Open the UIs in your browser:
- **Admin Portal (Send Notifications & Campaigns):** http://localhost:8080
- **Monitoring Dashboard (ClickHouse + Redis + Postgres):** http://localhost:8085
- **Email Receiver Inbox:** http://localhost:8091
- **SMS Receiver Inbox:** http://localhost:8092
- **In-App User App:** http://localhost:8093
- **Ingestion API Swagger Docs:** http://localhost:8000/docs

---

## 4. Building & Pushing to Docker Hub (MacBook Multi-Arch)

To build multi-architecture images (`linux/arm64` for M1/M2/M3/M4 Macs and `linux/amd64` for Intel Macs) and push them to your Docker Hub account:

1. Log in to Docker Hub:
   ```bash
   docker login
   ```
2. Make the build script executable and run it:
   ```bash
   chmod +x build-and-push.sh
   DOCKERHUB_USERNAME=your_dockerhub_username IMAGE_TAG=v1.0 ./build-and-push.sh
   ```
3. Run on any MacBook directly from Docker Hub:
   ```bash
   DOCKERHUB_USERNAME=your_dockerhub_username IMAGE_TAG=v1.0 docker compose pull
   DOCKERHUB_USERNAME=your_dockerhub_username IMAGE_TAG=v1.0 docker compose up -d
   ```

---

## 5. Testing Key System Design Scenarios

1. **End-to-End Transactional Notification & Read Tracking**
   - Open **Admin Portal** (`http://localhost:8080`), select `user-5001` and `user-5002`, Priority `P1`, Category `ORDER_UPDATE`, and click **Dispatch Notification**.
   - Check **Email Receiver** (`8091`) and **In-App User App** (`8093`). Click **Mark READ** in the In-App UI.
   - Watch **Monitoring Dashboard** (`8085`) update `Delivered`, `Read`, and ClickHouse `delivery_events`.
2. **DND Enforcement & Security Bypass**
   - In the Admin Portal, click **Enable 24h DND** on `user-5002`.
   - Send an `ORDER_UPDATE` notification: it will be deferred (or `EXPIRED` with `EXPIRES_DURING_DND` if expiry < 24h).
   - Send a `SECURITY` (`P0`) notification to `user-5002`: it bypasses DND and delivers immediately.
3. **Retries & Circuit Breaker**
   - Open **SMS Receiver** (`8092`), set Failure Mode to **Simulate Outage (503)**, and click **Apply Provider Sim**.
   - Send 3+ SMS notifications from the Admin Portal. Watch `delivery-worker` logs retry with exponential backoff + jitter and trip the Redis circuit breaker (`OPEN` on port `8085`).
   - Switch SMS Receiver back to **Healthy (200 OK)**; after the 15s cooldown, the circuit transitions `HALF_OPEN` -> `CLOSED` and queued retries succeed.
4. **Bulk Campaign & Pause/Cancel**
   - Launch a **Black Friday** campaign in the Admin Portal (`ALL` users, `P3`) and inspect `campaign_metrics` in ClickHouse on the Monitoring Dashboard.

---

## 6. Debugging Guide

### View Service Logs
```bash
# Follow logs for a specific service
docker compose logs -f ingestion-api outbox-evaluator delivery-worker analytics-consumer
```

### Trace a Notification by Tracking ID
The API response and Admin Portal show a `tracking_id`. It is the notification ID and is carried through lifecycle logs and Kafka events.

```bash
TRACKING_ID=notif-REPLACE_WITH_ID
docker compose logs --no-color --since=30m admin-portal ingestion-api outbox-evaluator delivery-worker email-receiver sms-receiver inapp-receiver analytics-consumer \
  | grep -F "tracking_id=$TRACKING_ID"

# Query operational notification status using the same ID
curl "http://localhost:8000/api/v1/notifications/$TRACKING_ID"
```

ClickHouse stores the same identifier as `notification_id`:

```bash
docker exec notif-clickhouse clickhouse-client --database notifications_analytics --query \
  "SELECT event_time, event_type, delivery_id, modality, provider_id, error_code FROM delivery_events WHERE notification_id='notif-REPLACE_WITH_ID' ORDER BY event_time"
```

The Monitoring Dashboard at `http://localhost:8085` also provides a **Notification Lifecycle** section. Select a notification ID to view its persisted service lifecycle logs alongside ClickHouse delivery events. New lifecycle logs are stored in PostgreSQL's `notification_lifecycle_logs` table; the dashboard initializes this table automatically for existing database volumes.

### Inspect PostgreSQL Operational State
```bash
# Opening sql shell on the terminal
docker exec -it notif-postgres psql -U notif_user -d notifications

# To enable list the record in tabular form:    \x
# To disable list the record in tabular form:   \x off
docker exec -it notif-postgres psql -U notif_user -d notifications -c \
  "SELECT delivery_id, user_id, modality, status, attempt_count, last_error FROM deliveries ORDER BY created_at DESC LIMIT 15;"

# Check unpublished outbox events (should stay 0 when healthy)
docker exec -it notif-postgres psql -U notif_user -d notifications -c \
  "SELECT status, COUNT(*) FROM outbox_events GROUP BY status;"

# Query service lifecycle logs by tracking ID
docker exec notif-postgres psql -U notif_user -d notifications -c \
  "SELECT created_at, service_name, event_name, details FROM notification_lifecycle_logs WHERE tracking_id='notif-REPLACE_WITH_ID' ORDER BY created_at, log_id;"
```

### Inspect ClickHouse Analytics Directly
```bash
docker exec -it notif-clickhouse clickhouse-client --database notifications_analytics --query \
  "SELECT event_type, modality, count() FROM delivery_events GROUP BY event_type, modality ORDER BY event_type;"

docker exec -it notif-clickhouse clickhouse-client --database notifications_analytics --query \
  "SELECT modality, sum(total_jobs), sum(delivered_jobs), sum(read_jobs), sum(failed_jobs) FROM campaign_metrics GROUP BY modality;"
```

### Inspect Redis Priority Queues & Circuit Breakers
```bash
docker exec -it notif-redis redis-cli ZCARD sched:P0
docker exec -it notif-redis redis-cli ZCARD sched:P1

#To view the full details of the first 10 items in sched:P1, first run ZRANGE to see what is stored in the Sorted Set:
docker exec -it notif-redis redis-cli ZRANGE sched:P1 0 9 WITHSCORES

docker exec -it notif-redis redis-cli GET cb:state:sms-provider-01
```

### Inspect Kafka Topics & Messages
```bash
docker exec -it notif-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

docker exec -it notif-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic delivery-events --from-beginning --max-messages 10
```

### Common MacBook Issues
- **Kafka slow to start on first boot**: `ingestion-api` and workers automatically retry up to 30 times (60s) waiting for Kafka/Postgres/ClickHouse. If a worker exits early, run `docker compose up -d`.
- **ClickHouse memory limit**: If ClickHouse restarts on a low-RAM Docker Desktop VM, increase Docker Desktop Memory to 6–8 GB.
- **Full Clean Reset (wipe all DBs, Kafka logs, Redis):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```

## Architecture

```mermaid
  flowchart LR
    %% Clients
    Admin["Admin Portal<br/>:8080"]
    User["User / Provider Actions"]

    %% Control plane
    API["Ingestion API<br/>:8000"]
    Outbox["Outbox Evaluator<br/>Preference + DND + Expansion"]
    Worker["Delivery Worker<br/>Priority Scheduler + Retries"]
    Monitor["Monitoring Dashboard<br/>:8085"]
    Analytics["Analytics Consumer"]

    %% Data stores
    Postgres[("PostgreSQL<br/>Notifications • Outbox • Deliveries")]
    Redis[("Redis<br/>Priority Queues • Cache • Circuit Breakers")]
    Kafka[("Kafka<br/>notification-created • delivery-events • DLQ")]
    ClickHouse[("ClickHouse<br/>Delivery Events • Campaign Metrics")]

    %% Receivers
    Email["Email Receiver<br/>:8091"]
    SMS["SMS Receiver<br/>:8092"]
    InApp["In-App Receiver<br/>:8093"]

    %% Ingestion
    Admin -->|"Create / campaign / preferences"| API
    API -->|"Transactional writes"| Postgres
    API <-->|"Preference cache"| Redis

    %% Outbox and expansion
    Postgres -->|"Poll outbox events"| Outbox
    Outbox -->|"Publish notification-created"| Kafka
    Kafka -->|"Consume notification-created"| Outbox
    Outbox -->|"Create deliveries + preference checks"| Postgres
    Outbox -->|"DND evaluation + preference cache"| Redis
    Outbox -->|"Enqueue UUIDv5 jobs"| Redis
    Outbox -->|"Lifecycle events"| Kafka

    %% Delivery
    Redis -->|"Weighted P0/P1/P2/P3 dequeue"| Worker
    Worker <-->|"Lease, expiry, retry, status"| Postgres
    Worker -->|"Route delivery"| Email
    Worker -->|"Route delivery"| SMS
    Worker -->|"Route delivery"| InApp
    Worker -->|"Delivery events + DLQ"| Kafka
    Worker <-->|"Circuit breaker state"| Redis

    %% Provider callbacks
    Email -->|"Delivery / bounce webhooks"| API
    SMS -->|"Delivery / bounce webhooks"| API
    User -->|"Read acknowledgement"| InApp
    InApp -->|"Read acknowledgement"| API
    API -->|"Lifecycle events"| Kafka
    API -->|"Acknowledge / update status"| Postgres

    %% Analytics and monitoring
    Kafka -->|"Consume delivery-events"| Analytics
    Analytics -->|"Idempotent event processing"| Postgres
    Analytics -->|"Delivery metrics"| ClickHouse

    Monitor -->|"Operational metrics"| Postgres
    Monitor -->|"Queue and circuit status"| Redis
    Monitor -->|"Analytics queries"| ClickHouse
    Monitor -.->|"Optional"| Admin
```
