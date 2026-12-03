# Notification Lifecycle: End-to-End Flow

This document follows a notification from creation through dispatch and delivery acknowledgement in this repository. It describes the implemented HTTP, Kafka, database, and Redis exchanges, with representative payloads. Generated IDs, timestamps, and message content are examples; actual values are created at runtime.

## 1. Identifiers and outcomes

- **`tracking_id` is the same value as `notification_id`** (`notif-` plus 12 hexadecimal characters).
- Each recipient/modality combination gets its own deterministic `delivery_id` (UUIDv5 of `notification_id:user_id:modality`). A notification can therefore have multiple delivery jobs, all correlated by one tracking ID.
- For **EMAIL/SMS**, the receiver first accepts the send request; a later provider webhook is the delivery acknowledgement.
- For **IN_APP**, storing the notification in the inbox marks the delivery `DELIVERED`; a later user action can acknowledge it as `READ`.

## 2. Services and data stores

| Component | Role in this flow |
|---|---|
| Admin Portal (`:8080`) | Sends the browser's create request to the Ingestion API through `/proxy/{path}` and returns its response. |
| Ingestion API (`:8000`) | Validates the request, assigns IDs/defaults, writes the notification and outbox row in PostgreSQL, and accepts acknowledgements/webhooks. |
| PostgreSQL (`:5432`) | Operational source of truth: `notifications`, `outbox_events`, `users`, `user_preferences`, `user_dnd_schedule`, `channel_providers`, `deliveries`, `delivery_attempts`, `processed_events`, `inapp_inbox`, and `notification_lifecycle_logs`. |
| Outbox Evaluator | Relays outbox rows to Kafka, expands notifications into recipient/modality deliveries, checks preferences and DND, and schedules eligible jobs in Redis. |
| Kafka (`:9092`) | Carries `notification-created` and `delivery-events`. Terminal failures can be sent to `delivery-dlq`. |
| Redis (`:6379`) | Caches preferences and holds priority queues (`sched:P0` through `sched:P3`) and provider circuit-breaker state. |
| Delivery Worker | Claims due jobs, rechecks expiry/preferences, records attempts, and calls the modality receiver. |
| Email/SMS Receiver (`:8091` / `:8092`) | Simulates provider acceptance and asynchronously calls the Ingestion API with a delivery webhook. Messages are held in memory in this simulator. |
| In-App Receiver (`:8093`) | Writes the delivery to PostgreSQL `inapp_inbox` and forwards user acknowledgements to the Ingestion API. |
| Analytics Consumer | Consumes `delivery-events`, deduplicates with PostgreSQL, then writes event and aggregate rows to ClickHouse. |
| ClickHouse (`:8123`) | Stores `delivery_events` and `campaign_metrics` for analytics and the dashboard. |
| Monitoring Dashboard (`:8085`) | Read-only observer: queries PostgreSQL, Redis, and ClickHouse; it is not in the delivery path. |

### Architecture diagram

```mermaid
flowchart LR
    Browser["User / Admin Browser"]
    Admin["Admin Portal :8080"]
    API["Ingestion API :8000"]
    PG[("PostgreSQL<br/>notifications, outbox, deliveries,<br/>attempts, acknowledgements, lifecycle logs")]
    Relay["Outbox Relay<br/>(Outbox Evaluator)"]
    Expand["Expansion & Preference Evaluator<br/>(Outbox Evaluator)"]
    Kafka[("Kafka<br/>notification-created<br/>delivery-events<br/>delivery-dlq")]
    Redis[("Redis<br/>preference cache<br/>sched:P0..P3<br/>circuit breakers")]
    Worker["Delivery Worker"]
    Router["ModalityRouter / HTTP Adapter"]
    Email["Email Receiver :8091"]
    SMS["SMS Receiver :8092"]
    InApp["In-App Receiver :8093"]
    Analytics["Analytics Consumer"]
    CH[("ClickHouse<br/>delivery_events<br/>campaign_metrics")]
    Monitor["Monitoring Dashboard :8085"]
    DockerLogs["Docker container logs / stdout"]
    Lifecycle["shared.lifecycle<br/>stdout + PostgreSQL log table"]

    Browser -->|"POST create notification"| Admin
    Admin -->|"proxy request / response"| API
    API -->|"transaction: notification + outbox"| PG
    Relay -->|"claim pending rows / mark published"| PG
    Relay -->|"notification-created"| Kafka
    Kafka -->|"notification-created"| Expand
    Expand -->|"users, preferences, DND, providers"| PG
    Expand <-->|"preference cache / priority queues"| Redis
    Expand -->|"DeliveryCreated / suppressed / expired"| Kafka
    Redis -->|"due delivery_id"| Worker
    Worker -->|"claim delivery, write attempt/status"| PG
    Worker --> Router
    Router --> Email
    Router --> SMS
    Router --> InApp
    InApp -->|"store inbox item"| PG
    Email -->|"provider webhook: DELIVERED / FAILED"| API
    SMS -->|"provider webhook: DELIVERED / FAILED"| API
    InApp -->|"user READ acknowledgement"| API
    API -->|"update delivery; emit acknowledgement event"| PG
    API -->|"delivery-events"| Kafka
    Worker -->|"dispatch / provider / failure events"| Kafka
    Kafka -->|"delivery-events"| Analytics
    Analytics -->|"processed_events dedupe"| PG
    Analytics -->|"event + aggregate rows"| CH
    API -.->|"log_lifecycle calls"| Lifecycle
    Relay -.->|"log_lifecycle calls"| Lifecycle
    Expand -.->|"log_lifecycle calls"| Lifecycle
    Worker -.->|"log_lifecycle calls"| Lifecycle
    Email -.->|"log_lifecycle calls"| Lifecycle
    SMS -.->|"log_lifecycle calls"| Lifecycle
    InApp -.->|"log_lifecycle calls"| Lifecycle
    Analytics -.->|"log_lifecycle calls"| Lifecycle
    Lifecycle --> PG
    Lifecycle -.->|"also writes stdout"| DockerLogs
    Monitor -->|"read operational state"| PG
    Monitor -->|"read queues / breaker state"| Redis
    Monitor -->|"read analytics and event history"| CH
```

The dotted stdout arrow represents container logs; it is not a request to the browser. `shared.lifecycle` writes structured lifecycle records to stdout and, when PostgreSQL is available, to `notification_lifecycle_logs`.

## 3. Detailed request, response, and event flow

The concrete example below uses one recipient and EMAIL. The expansion logic can create a separate delivery for each allowed modality; the In-App acknowledgement alternative is described in step 7.

### 3.1 Browser → Admin Portal → Ingestion API

The Admin Portal browser posts to its proxy. The proxy forwards the same method, query parameters, headers (except `host` and `content-length`), and body to the Ingestion API.

**Request** — `POST /proxy/api/v1/notifications` at the Admin Portal, forwarded as `POST /api/v1/notifications`:

```json
{
  "priority": "P1",
  "category": "ORDER_UPDATE",
  "recipients": [
    { "user_id": "user-5001" }
  ],
  "allowed_modalities": ["EMAIL"],
  "expires_at": "2026-12-03T11:00:00+00:00",
  "retry_policy": {
    "max_attempts": 3,
    "initial_delay_seconds": 5,
    "multiplier": 2,
    "max_delay_seconds": 60
  },
  "content": {
    "template_id": null,
    "subject": "Order 12345 confirmed",
    "body": "Your order has been confirmed.",
    "variables": {}
  }
}
```

The API also accepts `tenant_id`, `notification_type`, `idempotency_key`, `scheduled_at`, and template fields. In this example, omitted request fields use model defaults: `tenant_id="tenant-101"`, `notification_type="TRANSACTIONAL"`, and `template_version=1`. Missing idempotency keys and timestamps are generated/defaulted by the API. The Admin Portal example supplies `expires_at`; the example above is illustrative, not a live timestamp.

**Response** — HTTP `202 Accepted` (proxied unchanged to the browser):

```json
{
  "notification_id": "notif-a1b2c3d4e5f6",
  "tracking_id": "notif-a1b2c3d4e5f6",
  "status": "ACCEPTED",
  "recipient_count": 1,
  "created_at": "2026-12-03T09:00:00+00:00",
  "status_url": "/api/v1/notifications/notif-a1b2c3d4e5f6"
}
```

The API creates `tracking_id` as the `notification_id`. If the same tenant/idempotency key is replayed, the existing notification is returned with `idempotent_replay: true` instead of creating another one.

### 3.2 Ingestion API → PostgreSQL: notification and transactional outbox

Within one PostgreSQL transaction, the API:

1. Checks `(tenant_id, idempotency_key)` for an existing notification.
2. Inserts a row into `notifications` with status `ACCEPTED`, recipient IDs, modalities, retry policy, and the content object in `payload`.
3. Inserts a `PENDING` row into `outbox_events`.
4. Commits both rows together.

The content stored in the notification payload is represented as:

```json
{
  "template_id": null,
  "template_version": 1,
  "subject": "Order 12345 confirmed",
  "body": "Your order has been confirmed.",
  "variables": {}
}
```

The outbox payload is a CloudEvents-style envelope. Its `id`, `time`, generated IDs, and timestamps differ per request:

```json
{
  "specversion": "1.0",
  "id": "evt-<12-hex>",
  "source": "notification-ingestion",
  "type": "notification.created.v1",
  "subject": "notification/notif-a1b2c3d4e5f6",
  "time": "2026-12-03T09:00:00+00:00",
  "data": {
    "tenant_id": "tenant-101",
    "notification_id": "notif-a1b2c3d4e5f6",
    "tracking_id": "notif-a1b2c3d4e5f6",
    "campaign_id": "",
    "priority": 1,
    "category": "ORDER_UPDATE",
    "recipient_type": "INDIVIDUAL",
    "recipients": ["user-5001"],
    "allowed_modalities": ["EMAIL"],
    "scheduled_at": "2026-12-03T09:00:00+00:00",
    "expires_at": "2026-12-03T11:00:00+00:00",
    "max_retries": 3,
    "retry_policy": {
      "max_attempts": 3,
      "initial_delay_seconds": 5,
      "multiplier": 2,
      "max_delay_seconds": 60,
      "jitter_percentage": 20
    },
    "content": {
      "template_id": null,
      "template_version": 1,
      "subject": "Order 12345 confirmed",
      "body": "Your order has been confirmed.",
      "variables": {}
    }
  }
}
```

`priority` is numeric internally (`P1` → `1`). If `scheduled_at` is absent, it defaults to creation time; if `expires_at` is absent, it defaults to two hours after creation.

### 3.3 Outbox Evaluator → Kafka: `notification-created`

The outbox evaluator relay polls `PENDING` rows with `FOR UPDATE SKIP LOCKED`, publishes each stored payload to Kafka topic `notification-created` using the notification ID as the Kafka key, then marks the row `PUBLISHED` with `published_at`.

**Kafka message key:** `notif-a1b2c3d4e5f6`  
**Kafka value:** the exact outbox envelope shown above.

The evaluator's consumer reads this message, uses `data.tracking_id` (or `data.notification_id` as fallback), and commits the Kafka offset after successful expansion.

### 3.4 Outbox Evaluator: recipient expansion and scheduling

For each recipient, the evaluator reads operational data from PostgreSQL:

- `users`: contact details and timezone.
- `user_preferences`: category/modality permission and preference version.
- `user_dnd_schedule`: active do-not-disturb rules.
- `templates`: when content uses a template.
- `channel_providers`: enabled provider for each modality.

It may use Redis key `pref:{tenant_id}:{user_id}` as a 120-second preference cache. DND is evaluated against the current/requested schedule and expiry. Content templates/variables are rendered per user, including `user_name`.

For each allowed modality, it computes:

```text
delivery_id = UUIDv5(DNS namespace, "<notification_id>:<user_id>:<modality>")
```

For a valid EMAIL route, it inserts a row in table `deliveries` with status as `SCHEDULED` with rendered subject/body, contact, provider, priority, retry data, and expiry. It adds that delivery ID to Redis sorted set `sched:P1` with the eligible time as score. The scheduler later claims due entries from `sched:P0`…`sched:P3` using weighted priority scheduling.

If preferences disable a modality or the required email/phone contact is absent, the job is stored as `SUPPRESSED` and the evaluator emits `DeliverySuppressed`. If DND would defer past expiry (or it is already expired), the job is stored as `EXPIRED` and an appropriate event is emitted. These are terminal alternatives to provider dispatch.

For an eligible job, the evaluator publishes a `DeliveryCreated` record to Kafka topic `delivery-events`:

```json
{
  "event_id": "evt-<12-hex>",
  "event_type": "DeliveryCreated",
  "event_time": "2026-12-03T09:00:01+00:00",
  "tenant_id": "tenant-101",
  "campaign_id": "",
  "notification_id": "notif-a1b2c3d4e5f6",
  "tracking_id": "notif-a1b2c3d4e5f6",
  "delivery_id": "<deterministic UUIDv5>",
  "user_id": "user-5001",
  "modality": "EMAIL",
  "priority": 1,
  "provider_id": "email-provider-01",
  "error_code": ""
}
```

The Kafka key for delivery events is `delivery_id`. This event is for event tracking/analytics; the actual work queue is Redis.

### 3.5 Delivery Worker → Receiver: dispatch request

The worker removes a due ID from the appropriate Redis priority set, then atomically claims its PostgreSQL delivery row by setting `IN_PROGRESS`, incrementing `attempt_count`, and adding a 30-second lease. It checks expiry, campaign state, and whether user preferences changed; it looks up the active provider and records a `delivery_attempts` row.

The `HttpReceiverAdapter` sends this JSON to the provider endpoint stored in `channel_providers` (Compose routes to the matching receiver's `/api/send`):

```json
{
  "delivery_id": "<deterministic UUIDv5>",
  "notification_id": "notif-a1b2c3d4e5f6",
  "tracking_id": "notif-a1b2c3d4e5f6",
  "tenant_id": "tenant-101",
  "user_id": "user-5001",
  "modality": "EMAIL",
  "recipient": "aarav.sharma@example.com",
  "subject": "Order 12345 confirmed",
  "body": "Your order has been confirmed.",
  "priority": 1,
  "idempotency_key": "notif-a1b2c3d4e5f6:user-5001:EMAIL",
  "provider_id": "email-provider-01"
}
```

Before calling the receiver, the worker emits a `DeliveryDispatched` event to `delivery-events`. The adapter returns the HTTP status and JSON body to the worker in an internal object shaped like:

```json
{
  "http_status": 200,
  "body": {
    "provider_message_id": "email-<10-hex>",
    "status": "ACCEPTED"
  }
}
```

The receiver's actual successful HTTP response is HTTP `200` with the body shown above. The worker stores the provider message ID and marks an EMAIL/SMS delivery `PROVIDER_ACCEPTED`—this is not yet a final delivery confirmation. It emits `ProviderAccepted` to `delivery-events`.

When failure simulation is enabled, the receiver instead returns an error body such as:

```json
{
  "error": "SIMULATED_PROVIDER_UNAVAILABLE"
}
```

with HTTP `503` (or `429` / `504` for the other configured failure modes). The worker records the attempt and either schedules a retry or marks the delivery failed according to the response and retry policy.

**In-App variation:** the receiver writes the inbox row to PostgreSQL `inapp_inbox` before responding:

```json
{
  "provider_message_id": "inapp-<first-10-characters-of-delivery_id>",
  "status": "DELIVERED"
}
```

The worker marks the In-App delivery `DELIVERED` immediately and emits `DeliverySucceeded`.

### 3.6 Receiver → Ingestion API: EMAIL/SMS delivery webhook

For EMAIL/SMS, the simulator stores a message and schedules an automatic webhook about 1.2 seconds later (or it can be triggered manually from the receiver UI). It sends:

**Request** — `POST /api/v1/webhooks/providers/{provider_id}/events`:

```json
{
  "provider_message_id": "email-<10-hex>",
  "event_id": "wh-<12-hex>",
  "event_type": "DELIVERED",
  "event_time": "2026-12-03T09:00:03+00:00",
  "recipient": "aarav.sharma@example.com",
  "error_code": "",
  "metadata": {
    "delivery_id": "<deterministic UUIDv5>",
    "tracking_id": "notif-a1b2c3d4e5f6"
  }
}
```

The API deduplicates `event_id` in PostgreSQL `processed_events`, resolves the delivery from `metadata.delivery_id` (or provider message ID fallback), updates `deliveries` to `DELIVERED` for a `DELIVERED` event (or `FAILED` for a failure/bounce), and publishes a `DeliverySucceeded` or `DeliveryFailed` event to Kafka `delivery-events`.

**Response** — HTTP `200`:

```json
{
  "status": "ACCEPTED",
  "delivery_id": "<deterministic UUIDv5>"
}
```

If the same webhook event ID is received again, the response is:

```json
{ "status": "DUPLICATE_IGNORED" }
```

The receiver records whether its callback was accepted/rejected in its lifecycle logs. The callback's HTTP response body is not otherwise used by the sender.

### 3.7 In-App user acknowledgement: `READ`

The In-App receiver UI's **Mark READ** action calls its own endpoint:

```text
POST /api/inapp/ack?delivery_id=<delivery_id>&user_id=user-5001&event_type=READ
```

The receiver looks up the notification ID in `inapp_inbox`, then forwards the following JSON to the Ingestion API:

**Request** — `POST /api/v1/deliveries/{delivery_id}/acknowledgements`:

```json
{
  "user_id": "user-5001",
  "device_id": "inapp-web-container",
  "event_type": "READ",
  "event_id": "ack-<10-hex>"
}
```

`event_time` is optional and omitted by this caller; the Ingestion API uses its current UTC time. It deduplicates `event_id`, updates the delivery and `inapp_inbox` row to `READ`, sets `read_at`, and publishes `NotificationRead` to `delivery-events`.

**Response** — HTTP `200` from the Ingestion API, passed through by the receiver:

```json
{
  "delivery_id": "<deterministic UUIDv5>",
  "acknowledgement_status": "RECORDED"
}
```

Duplicate acknowledgement response:

```json
{
  "delivery_id": "<deterministic UUIDv5>",
  "acknowledgement_status": "DUPLICATE_IGNORED"
}
```

The `DELIVERED` acknowledgement event is also accepted by this endpoint, but a user READ is the normal In-App action. EMAIL/SMS use the provider webhook for delivery confirmation; this code does not implement an end-user email/SMS read receipt.

### 3.8 Kafka `delivery-events` → Analytics Consumer → ClickHouse

The Analytics Consumer independently consumes every event on `delivery-events`. For each event it:

1. Inserts `event_id` into PostgreSQL `processed_events` under consumer name `clickhouse-analytics` to deduplicate.
2. Writes the event to ClickHouse `delivery_events`.
3. Writes an increment row to `campaign_metrics` (for example, `delivered_jobs=1` for `DeliverySucceeded`, `read_jobs=1` for `NotificationRead`).
4. Commits the Kafka offset and records a lifecycle log.

The ClickHouse event row contains `notification_id` (the same value as `tracking_id`), not a separate `tracking_id` column:

```json
{
  "event_id": "evt-<12-hex>",
  "tenant_id": "tenant-101",
  "campaign_id": "ad-hoc",
  "notification_id": "notif-a1b2c3d4e5f6",
  "delivery_id": "<deterministic UUIDv5>",
  "user_id": "user-5001",
  "modality": "EMAIL",
  "event_type": "DeliverySucceeded",
  "event_time": "2026-12-03 09:00:03.000",
  "priority": 1,
  "provider_id": "email-provider-01",
  "error_code": ""
}
```

### 3.9 Lifecycle logs and dashboard

Services call `shared.lifecycle.log_lifecycle(logger, event, tracking_id, **fields)`. Each call writes a structured log line to stdout and attempts to persist `tracking_id`, service name, event name, JSON details, and database insertion timestamp in PostgreSQL `notification_lifecycle_logs`. Persistence errors are reported but do not fail the notification operation.

The Monitoring Dashboard:

- Lists notification timestamp, ID, and subject from PostgreSQL.
- On ID selection, returns lifecycle records from PostgreSQL plus matching historical delivery events from ClickHouse.
- Also reads Redis queue/circuit-breaker state and ClickHouse aggregate metrics.

The dashboard is an observer and does not forward, schedule, or acknowledge notifications.

### Example correlated logs for the payloads above

The following is a representative EMAIL trace using the same sample notification and request values. For this trace, the generated values are:

```text
tracking_id       = notif-a1b2c3d4e5f6
notification event= evt-111111111111
outbox row ID     = 00000000-0000-4000-8000-000000000001
delivery_id       = de510a6b-5104-5fee-84b8-4cf9c7c58696
provider_message  = email-abcdef1234
webhook event     = wh-111111111111
```

Timestamps, client IP, duration, worker hostname/PID, and generated IDs are illustrative. `shared.lifecycle` formats string fields using Python representations (single quotes), and omits fields whose value is `None`.

```text
2026-12-03 09:00:00,001 [ingestion-api] INFO: lifecycle event=notification_creation_started tracking_id=notif-a1b2c3d4e5f6 tenant_id='tenant-101' recipient_type='INDIVIDUAL' recipient_count=1
2026-12-03 09:00:00,008 [ingestion-api] INFO: lifecycle event=notification_accepted_outbox_persisted tracking_id=notif-a1b2c3d4e5f6 tenant_id='tenant-101' recipient_type='INDIVIDUAL' recipient_count=1 priority='P1'
2026-12-03 09:00:00,009 [ingestion-api] INFO: API request method=POST path=/api/v1/notifications status=202 client=172.21.0.5 duration_ms=8.4 request_body={"priority":"P1","category":"ORDER_UPDATE","recipients":[{"user_id":"user-5001"}],"allowed_modalities":["EMAIL"],"expires_at":"2026-12-03T11:00:00+00:00","retry_policy":{"max_attempts":3,"initial_delay_seconds":5,"multiplier":2,"max_delay_seconds":60},"content":{"template_id":null,"subject":"Order 12345 confirmed","body":"Your order has been confirmed.","variables":{}}}
2026-12-03 09:00:00,011 [admin-portal] INFO: lifecycle event=admin_request_accepted tracking_id=notif-a1b2c3d4e5f6 operation='notifications' http_status=202

2026-12-03 09:00:00,520 [outbox-evaluator] INFO: lifecycle event=outbox_published tracking_id=notif-a1b2c3d4e5f6 outbox_event_id='00000000-0000-4000-8000-000000000001' aggregate_id='notif-a1b2c3d4e5f6'
2026-12-03 09:00:00,530 [outbox-evaluator] INFO: lifecycle event=notification_expansion_started tracking_id=notif-a1b2c3d4e5f6 recipient_count=1 modality_count=1 event_id='evt-111111111111'
2026-12-03 09:00:00,540 [outbox-evaluator] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-a1b2c3d4e5f6 delivery_event='DeliveryCreated' delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:00,550 [outbox-evaluator] INFO: lifecycle event=notification_expansion_completed tracking_id=notif-a1b2c3d4e5f6 recipient_count=1 event_id='evt-111111111111'

2026-12-03 09:00:01,001 [delivery-worker] INFO: lifecycle event=delivery_claimed tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL' attempt=1 worker_id='worker-host-1234'
2026-12-03 09:00:01,003 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-a1b2c3d4e5f6 delivery_event='DeliveryDispatched' delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,005 [delivery-worker] INFO: lifecycle event=provider_dispatch_started tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,010 [receiver-email] INFO: lifecycle event=receiver_delivery_received tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' receiver_mode='EMAIL' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:01,013 [receiver-email] INFO: lifecycle event=receiver_delivery_accepted tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' provider_id='email-provider-01' provider_message_id='email-abcdef1234' webhook_mode='automatic'
2026-12-03 09:00:01,016 [delivery-worker] INFO: lifecycle event=provider_response_received tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' provider_id='email-provider-01' attempt=1 http_status=200
2026-12-03 09:00:01,018 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-a1b2c3d4e5f6 delivery_event='ProviderAccepted' delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL' provider_id='email-provider-01' attempt=1

2026-12-03 09:00:02,301 [ingestion-api] INFO: lifecycle event=provider_webhook_processed tracking_id=notif-a1b2c3d4e5f6 provider_id='email-provider-01' delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' event_type='DELIVERED' event_id='wh-111111111111'
2026-12-03 09:00:02,302 [ingestion-api] INFO: API request method=POST path=/api/v1/webhooks/providers/email-provider-01/events status=200 client=172.21.0.7 duration_ms=5.1 request_body={"provider_message_id":"email-abcdef1234","event_id":"wh-111111111111","event_type":"DELIVERED","event_time":"2026-12-03T09:00:02+00:00","recipient":"aarav.sharma@example.com","error_code":"","metadata":{"delivery_id":"de510a6b-5104-5fee-84b8-4cf9c7c58696","tracking_id":"notif-a1b2c3d4e5f6"}}
2026-12-03 09:00:02,302 [receiver-email] INFO: lifecycle event=provider_webhook_callback_sent tracking_id=notif-a1b2c3d4e5f6 delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' provider_id='email-provider-01' event_type='DELIVERED' http_status=200
2026-12-03 09:00:02,450 [analytics-consumer] INFO: lifecycle event=analytics_event_persisted tracking_id=notif-a1b2c3d4e5f6 event_id='wh-111111111111' event_type='DeliverySucceeded' delivery_id='de510a6b-5104-5fee-84b8-4cf9c7c58696' modality='EMAIL'
```

For the In-App `READ` branch, the same notification has a different delivery ID because the modality is part of the UUIDv5 input. Its key lifecycle lines look like:

```text
2026-12-03 09:00:01,010 [receiver-in_app] INFO: lifecycle event=receiver_delivery_received tracking_id=notif-a1b2c3d4e5f6 delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8' receiver_mode='IN_APP' modality='IN_APP' provider_id='inapp-provider-01'
2026-12-03 09:00:01,014 [receiver-in_app] INFO: lifecycle event=inapp_delivery_stored tracking_id=notif-a1b2c3d4e5f6 delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8'
2026-12-03 09:00:01,020 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-a1b2c3d4e5f6 delivery_event='DeliverySucceeded' delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8' modality='IN_APP' provider_id='inapp-provider-01' attempt=1
2026-12-03 09:00:10,101 [ingestion-api] INFO: lifecycle event=delivery_acknowledgement_recorded tracking_id=notif-a1b2c3d4e5f6 delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8' event_type='READ' event_id='ack-abcdef1234'
2026-12-03 09:00:10,102 [ingestion-api] INFO: API request method=POST path=/api/v1/deliveries/33f902b4-cba2-5140-bf39-4e142d4ebda8/acknowledgements status=200 client=172.21.0.8 duration_ms=4.7 request_body={"user_id":"user-5001","device_id":"inapp-web-container","event_type":"READ","event_id":"ack-abcdef1234"}
2026-12-03 09:00:10,103 [receiver-in_app] INFO: lifecycle event=inapp_acknowledgement_submitted tracking_id=notif-a1b2c3d4e5f6 delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8' event_type='READ'
2026-12-03 09:00:10,250 [analytics-consumer] INFO: lifecycle event=analytics_event_persisted tracking_id=notif-a1b2c3d4e5f6 event_id='ack-abcdef1234' event_type='NotificationRead' delivery_id='33f902b4-cba2-5140-bf39-4e142d4ebda8' modality='IN_APP'
```

**Log/payload distinction:** the Ingestion API middleware logs the complete non-empty inbound HTTP body as `request_body`. Lifecycle lines show only the fields passed to `log_lifecycle`; they do not dump the full provider request, provider response body, or Kafka message. The values above align those summary fields with the request/event examples in this document. Timestamps are illustrative; asynchronous callbacks and Kafka consumers can make lines appear later or out of order across containers.

### Bulk campaign instance: VIP segment

This example uses the Admin Portal's campaign workflow. It launches one campaign for the seeded `vip-customers` segment, which resolves to `user-5004` and `user-5005`. Both have EMAIL enabled for `MARKETING`, so this example produces two eligible EMAIL delivery jobs. The segment query has no `ORDER BY`, so the recipient array order can vary.

#### Campaign request and response

**Request** — `POST /proxy/api/v1/campaigns`, forwarded to `POST /api/v1/campaigns`:

```json
{
  "campaign_name": "VIP year-end offer",
  "priority": "P2",
  "category": "MARKETING",
  "audience": {
    "type": "SEGMENT",
    "segment_id": "vip-customers"
  },
  "allowed_modalities": ["EMAIL"],
  "content": {
    "template_id": null,
    "subject": "VIP offer: 20% off",
    "body": "Enjoy 20% off your next order.",
    "variables": {}
  },
  "auto_launch": true
}
```

With `auto_launch: true`, the API creates a `RUNNING` campaign, resolves the segment, and in the same PostgreSQL transaction creates a campaign notification plus its pending outbox row.

**Response** — HTTP `202 Accepted`:

```json
{
  "campaign_id": "campaign-c1c2c3c4c5",
  "tracking_id": "notif-b1b2b3b4b5b6",
  "notification_id": "notif-b1b2b3b4b5b6",
  "status": "RUNNING",
  "status_url": "/api/v1/campaigns/campaign-c1c2c3c4c5"
}
```

The campaign ID identifies the campaign; its generated notification ID is the tracking ID shared by all deliveries in this campaign. The operational `notifications` row has `notification_type='BULK'`, `recipient_type='BULK'`, `campaign_id='campaign-c1c2c3c4c5'`, and recipients `["user-5004","user-5005"]`.

#### Campaign outbox and Kafka event

The API stores one `campaigns` row, one `notifications` row, and one `outbox_events` row. The event data carries the resolved user IDs and common tracking ID:

```json
{
  "specversion": "1.0",
  "id": "evt-c1c2c3c4c5c6",
  "source": "campaign-orchestrator",
  "type": "notification.created.v1",
  "subject": "campaign/campaign-c1c2c3c4c5",
  "time": "2026-12-03T09:00:00+00:00",
  "data": {
    "tenant_id": "tenant-101",
    "notification_id": "notif-b1b2b3b4b5b6",
    "tracking_id": "notif-b1b2b3b4b5b6",
    "campaign_id": "campaign-c1c2c3c4c5",
    "priority": 2,
    "category": "MARKETING",
    "recipient_type": "BULK",
    "recipients": ["user-5004", "user-5005"],
    "allowed_modalities": ["EMAIL"],
    "scheduled_at": "2026-12-03T09:00:00+00:00",
    "expires_at": "2026-12-04T09:00:00+00:00",
    "max_retries": 3,
    "retry_policy": {
      "max_attempts": 3,
      "initial_delay_seconds": 5,
      "multiplier": 2,
      "max_delay_seconds": 60,
      "jitter_percentage": 20
    },
    "content": {
      "template_id": null,
      "template_version": 1,
      "subject": "VIP offer: 20% off",
      "body": "Enjoy 20% off your next order.",
      "variables": {}
    }
  }
}
```

Unlike the individual-notification example, the outbox row's `aggregate_id` and Kafka key are the **campaign ID**, because the row is a `CAMPAIGN` aggregate. The evaluator still extracts `data.tracking_id` for notification lifecycle logs.

#### Fan-out into delivery requests

The Outbox Evaluator sets the campaign notification to `PROCESSING`, checks each recipient's preference/DND state, and creates one deterministic delivery per eligible recipient/modality pair. For this sample:

| Recipient | Email loaded from `users` | `delivery_id` |
|---|---|---|
| `user-5004` | `sofia.martinez@example.com` | `d077e05e-c20e-51e6-9494-4c00edff7fc2` |
| `user-5005` | `kenji.takahashi@example.com` | `1dfc3847-6727-531e-bbdf-ec9ac45888c9` |

It inserts two `SCHEDULED` rows in `deliveries`, adds both IDs to Redis `sched:P2`, and emits one `DeliveryCreated` event per delivery on Kafka `delivery-events`. Each event has the same `notification_id`, `tracking_id`, and `campaign_id`, but a different `delivery_id` and `user_id`.

When due, each job independently produces a `POST /api/send` request. These are two separate HTTP requests, not one batch request.

**Request A** — user `user-5004`:

```json
{
  "delivery_id": "d077e05e-c20e-51e6-9494-4c00edff7fc2",
  "notification_id": "notif-b1b2b3b4b5b6",
  "tracking_id": "notif-b1b2b3b4b5b6",
  "tenant_id": "tenant-101",
  "user_id": "user-5004",
  "modality": "EMAIL",
  "recipient": "sofia.martinez@example.com",
  "subject": "VIP offer: 20% off",
  "body": "Enjoy 20% off your next order.",
  "priority": 2,
  "idempotency_key": "notif-b1b2b3b4b5b6:user-5004:EMAIL",
  "provider_id": "email-provider-01"
}
```

**Request B** — user `user-5005` has the same content/provider, with these recipient-specific values:

```json
{
  "delivery_id": "1dfc3847-6727-531e-bbdf-ec9ac45888c9",
  "notification_id": "notif-b1b2b3b4b5b6",
  "tracking_id": "notif-b1b2b3b4b5b6",
  "tenant_id": "tenant-101",
  "user_id": "user-5005",
  "modality": "EMAIL",
  "recipient": "kenji.takahashi@example.com",
  "subject": "VIP offer: 20% off",
  "body": "Enjoy 20% off your next order.",
  "priority": 2,
  "idempotency_key": "notif-b1b2b3b4b5b6:user-5005:EMAIL",
  "provider_id": "email-provider-01"
}
```

Each receiver request returns HTTP `200` with its own provider message ID:

```json
{
  "provider_message_id": "email-1111111111",
  "status": "ACCEPTED"
}
```

For Request B, the response has the same shape with its provider message ID:

```json
{
  "provider_message_id": "email-2222222222",
  "status": "ACCEPTED"
}
```

The Worker records each delivery as `PROVIDER_ACCEPTED`. Each receiver later sends its own `DELIVERED` provider webhook; the webhook body and API response use the shapes shown in step 3.6, with the corresponding delivery ID, provider message ID, and a distinct webhook event ID. The Ingestion API updates each delivery to `DELIVERED`; the Analytics Consumer independently stores each `DeliverySucceeded` event in ClickHouse.

The campaign's EMAIL deliveries do not produce a user READ acknowledgement in this example. If `IN_APP` is also allowed, each recipient gets a separate In-App delivery and can acknowledge that delivery as `READ`, as shown in step 3.7.

#### Correlated campaign logs

These are representative lifecycle entries for the bulk instance. Each recipient produces its own per-delivery lines:

```text
2026-12-03 09:00:00,001 [ingestion-api] INFO: lifecycle event=campaign_notification_accepted tracking_id=notif-b1b2b3b4b5b6 tenant_id='tenant-101' campaign_id='campaign-c1c2c3c4c5' status='RUNNING'
2026-12-03 09:00:00,002 [ingestion-api] INFO: Campaign created tenant_id=tenant-101 campaign_id=campaign-c1c2c3c4c5 status=RUNNING auto_launch=True
2026-12-03 09:00:00,003 [ingestion-api] INFO: API request method=POST path=/api/v1/campaigns status=202 client=172.21.0.5 duration_ms=9.1 request_body={"campaign_name":"VIP year-end offer","priority":"P2","category":"MARKETING","audience":{"type":"SEGMENT","segment_id":"vip-customers"},"allowed_modalities":["EMAIL"],"content":{"template_id":null,"subject":"VIP offer: 20% off","body":"Enjoy 20% off your next order.","variables":{}},"auto_launch":true}
2026-12-03 09:00:00,004 [admin-portal] INFO: lifecycle event=admin_request_accepted tracking_id=notif-b1b2b3b4b5b6 operation='campaigns' http_status=202
2026-12-03 09:00:00,520 [outbox-evaluator] INFO: lifecycle event=outbox_published tracking_id=notif-b1b2b3b4b5b6 outbox_event_id='00000000-0000-4000-8000-000000000002' aggregate_id='campaign-c1c2c3c4c5'
2026-12-03 09:00:00,530 [outbox-evaluator] INFO: lifecycle event=notification_expansion_started tracking_id=notif-b1b2b3b4b5b6 recipient_count=2 modality_count=1 event_id='evt-c1c2c3c4c5c6'
2026-12-03 09:00:00,540 [outbox-evaluator] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='DeliveryCreated' delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:00,541 [outbox-evaluator] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='DeliveryCreated' delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:00,550 [outbox-evaluator] INFO: lifecycle event=notification_expansion_completed tracking_id=notif-b1b2b3b4b5b6 recipient_count=2 event_id='evt-c1c2c3c4c5c6'

2026-12-03 09:00:01,001 [delivery-worker] INFO: lifecycle event=delivery_claimed tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL' attempt=1 worker_id='worker-host-1234'
2026-12-03 09:00:01,003 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='DeliveryDispatched' delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,005 [delivery-worker] INFO: lifecycle event=provider_dispatch_started tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,010 [receiver-email] INFO: lifecycle event=receiver_delivery_received tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' receiver_mode='EMAIL' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:01,013 [receiver-email] INFO: lifecycle event=receiver_delivery_accepted tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' provider_id='email-provider-01' provider_message_id='email-1111111111' webhook_mode='automatic'
2026-12-03 09:00:01,016 [delivery-worker] INFO: lifecycle event=provider_response_received tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' provider_id='email-provider-01' attempt=1 http_status=200
2026-12-03 09:00:01,020 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='ProviderAccepted' delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL' provider_id='email-provider-01' attempt=1

2026-12-03 09:00:01,101 [delivery-worker] INFO: lifecycle event=delivery_claimed tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL' attempt=1 worker_id='worker-host-1234'
2026-12-03 09:00:01,103 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='DeliveryDispatched' delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,105 [delivery-worker] INFO: lifecycle event=provider_dispatch_started tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL' provider_id='email-provider-01' attempt=1
2026-12-03 09:00:01,110 [receiver-email] INFO: lifecycle event=receiver_delivery_received tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' receiver_mode='EMAIL' modality='EMAIL' provider_id='email-provider-01'
2026-12-03 09:00:01,113 [receiver-email] INFO: lifecycle event=receiver_delivery_accepted tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' provider_id='email-provider-01' provider_message_id='email-2222222222' webhook_mode='automatic'
2026-12-03 09:00:01,116 [delivery-worker] INFO: lifecycle event=provider_response_received tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' provider_id='email-provider-01' attempt=1 http_status=200
2026-12-03 09:00:01,120 [delivery-worker] INFO: lifecycle event=delivery_event_enqueued tracking_id=notif-b1b2b3b4b5b6 delivery_event='ProviderAccepted' delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL' provider_id='email-provider-01' attempt=1

2026-12-03 09:00:02,213 [ingestion-api] INFO: lifecycle event=provider_webhook_processed tracking_id=notif-b1b2b3b4b5b6 provider_id='email-provider-01' delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' event_type='DELIVERED' event_id='wh-222222222222'
2026-12-03 09:00:02,214 [ingestion-api] INFO: API request method=POST path=/api/v1/webhooks/providers/email-provider-01/events status=200 client=172.21.0.7 duration_ms=5.1 request_body={"provider_message_id":"email-1111111111","event_id":"wh-222222222222","event_type":"DELIVERED","event_time":"2026-12-03T09:00:02.213000+00:00","recipient":"sofia.martinez@example.com","error_code":"","metadata":{"delivery_id":"d077e05e-c20e-51e6-9494-4c00edff7fc2","tracking_id":"notif-b1b2b3b4b5b6"}}
2026-12-03 09:00:02,215 [receiver-email] INFO: lifecycle event=provider_webhook_callback_sent tracking_id=notif-b1b2b3b4b5b6 delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' provider_id='email-provider-01' event_type='DELIVERED' http_status=200
2026-12-03 09:00:02,313 [ingestion-api] INFO: lifecycle event=provider_webhook_processed tracking_id=notif-b1b2b3b4b5b6 provider_id='email-provider-01' delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' event_type='DELIVERED' event_id='wh-333333333333'
2026-12-03 09:00:02,314 [ingestion-api] INFO: API request method=POST path=/api/v1/webhooks/providers/email-provider-01/events status=200 client=172.21.0.7 duration_ms=5.1 request_body={"provider_message_id":"email-2222222222","event_id":"wh-333333333333","event_type":"DELIVERED","event_time":"2026-12-03T09:00:02.313000+00:00","recipient":"kenji.takahashi@example.com","error_code":"","metadata":{"delivery_id":"1dfc3847-6727-531e-bbdf-ec9ac45888c9","tracking_id":"notif-b1b2b3b4b5b6"}}
2026-12-03 09:00:02,315 [receiver-email] INFO: lifecycle event=provider_webhook_callback_sent tracking_id=notif-b1b2b3b4b5b6 delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' provider_id='email-provider-01' event_type='DELIVERED' http_status=200
2026-12-03 09:00:02,450 [analytics-consumer] INFO: lifecycle event=analytics_event_persisted tracking_id=notif-b1b2b3b4b5b6 event_id='wh-222222222222' event_type='DeliverySucceeded' delivery_id='d077e05e-c20e-51e6-9494-4c00edff7fc2' modality='EMAIL'
2026-12-03 09:00:02,550 [analytics-consumer] INFO: lifecycle event=analytics_event_persisted tracking_id=notif-b1b2b3b4b5b6 event_id='wh-333333333333' event_type='DeliverySucceeded' delivery_id='1dfc3847-6727-531e-bbdf-ec9ac45888c9' modality='EMAIL'
```

The middleware lines show the complete inbound webhook bodies. Lifecycle lines show summary fields; Kafka events also produce `analytics_event_persisted` logs for delivery events such as `DeliveryCreated`, `DeliveryDispatched`, `ProviderAccepted`, and `DeliverySucceeded`. Since webhook processing does not recalculate parent notification status, use the two `deliveries` rows and their webhook/ClickHouse events to verify final per-recipient outcomes.

If `auto_launch` is false, the API only creates the campaign in `CREATED` status; `tracking_id`/`notification_id` are `null`, and no notification or outbox event is generated. The current API has pause/resume/cancel routes but no create-notification/outbox launch route for a `CREATED` campaign. The campaign `throttling` value is stored, but this current expansion path does not consume it.

For an explicit recipient-list bulk send rather than a campaign, `POST /api/v1/notifications/multicast` uses the ordinary notification outbox flow with `recipient_type="MULTICAST"`; campaign bulk sends use the separate campaign path above.

## 4. Sequence diagram

The diagram shows one delivery. For a multi-recipient or multi-modality notification, expansion repeats the delivery portion for each recipient/modality pair. The two acknowledgement branches are alternatives.

```mermaid
sequenceDiagram
    autonumber
    actor Sender as Admin / Calling Client
    actor Recipient as Notification Recipient
    participant Portal as Admin Portal
    participant API as Ingestion API
    participant PG as PostgreSQL
    participant Relay as Outbox Relay
    participant Kafka
    participant Expand as Expansion Evaluator
    participant Redis
    participant Worker as Delivery Worker
    participant Receiver as Modality Receiver
    participant Analytics as Analytics Consumer
    participant CH as ClickHouse

    Sender->>Portal: POST /proxy/api/v1/notifications<br/>CreateNotificationRequest JSON
    Portal->>API: POST /api/v1/notifications<br/>same request body
    API->>PG: BEGIN#59; insert notifications + PENDING outbox row
    PG-->>API: COMMIT
    API-->>Portal: 202 Accepted<br/>notification_id = tracking_id
    Portal-->>Sender: 202 Accepted JSON

    loop Outbox relay poll
        Relay->>PG: SELECT PENDING outbox rows<br/>FOR UPDATE SKIP LOCKED
        PG-->>Relay: CloudEvent payload
        Relay->>Kafka: Publish notification-created<br/>key = notification_id
        Relay->>PG: Mark PUBLISHED, set published_at
    end

    Kafka-->>Expand: notification-created message
    Expand->>PG: Read user, preferences, DND, template, provider
    PG-->>Expand: recipient/configuration rows
    Expand->>Redis: Read/write preference cache
    Redis-->>Expand: cached preferences (if present)
    Expand->>PG: Insert SCHEDULED delivery row
    Expand->>Redis: ZADD sched:Pn, score = eligible time
    Expand->>Kafka: Publish DeliveryCreated to delivery-events

    Redis-->>Worker: Due delivery_id from sched:Pn
    Worker->>PG: Claim lease#59; increment attempt#59; insert attempt row
    PG-->>Worker: Delivery + contact + rendered content
    Worker->>Kafka: Publish DeliveryDispatched
    Worker->>Receiver: POST /api/send<br/>delivery + tracking IDs, recipient, content, idempotency key
    Receiver-->>Worker: HTTP 200<br/>provider_message_id + status

    alt EMAIL / SMS
        Worker->>PG: Set PROVIDER_ACCEPTED#59; save provider message ID
        Worker->>Kafka: Publish ProviderAccepted
        Note over Receiver,API: Receiver schedules callback asynchronously
        Receiver->>API: POST provider webhook<br/>event_id, DELIVERED/FAILED, metadata.delivery_id + tracking_id
        API->>PG: Deduplicate webhook#59; update delivery
        API->>Kafka: Publish DeliverySucceeded / DeliveryFailed
        API-->>Receiver: 200 ACCEPTED + delivery_id
    else IN_APP
        Receiver->>PG: Insert inapp_inbox row as DELIVERED
        Receiver-->>Worker: HTTP 200<br/>status = DELIVERED
        Worker->>PG: Set delivery DELIVERED
        Worker->>Kafka: Publish DeliverySucceeded
        Recipient->>Receiver: POST /api/inapp/ack?event_type=READ
        Receiver->>API: POST /api/v1/deliveries/{id}/acknowledgements<br/>event_id + READ
        API->>PG: Deduplicate#59; update delivery + inbox to READ
        API->>Kafka: Publish NotificationRead
        API-->>Receiver: 200 RECORDED
        Receiver-->>Recipient: 200 acknowledgement response
    end

    opt Asynchronous analytics consumer
        Kafka-->>Analytics: delivery-events record
        Analytics->>PG: Deduplicate event_id
        Analytics->>CH: Insert delivery_events + campaign_metrics
        Analytics->>Kafka: Commit consumer offset
    end
```

Lifecycle logging is omitted from the sequence arrows for readability. Each service's `log_lifecycle` call writes its stdout log and attempts a PostgreSQL `notification_lifecycle_logs` insert inline with that service's processing.

## 5. Statuses and exception paths

- **Notification:** inserted as `ACCEPTED`; the evaluator changes it to `PROCESSING`. The worker may set a terminal parent status when all deliveries are inactive. Query delivery counts for per-channel truth.
- **Delivery:** normally `SCHEDULED` → `IN_PROGRESS` → `PROVIDER_ACCEPTED` → `DELIVERED` (EMAIL/SMS callback), or `SCHEDULED` → `IN_PROGRESS` → `DELIVERED` → `READ` (In-App).
- Preference opt-out, missing contact, campaign cancellation, and DND/expiry can lead to `SUPPRESSED` or `EXPIRED` without a receiver call.
- Retryable provider errors (including HTTP `429`, `500`, `502`, `503`, `504`, and dispatch exceptions) schedule retries in Redis until retry policy/expiry is reached. Non-retryable errors become `FAILED` and are sent to `delivery-dlq`.
- Delivery events and acknowledgements have event IDs and are deduplicated using `processed_events`. Provider delivery acceptance is distinct from final delivery webhook confirmation.

## 6. Operational caveats from the implementation

1. **Analytics checkpoint ordering:** the Analytics Consumer commits the PostgreSQL `processed_events` dedup row before inserting into ClickHouse. If the ClickHouse insert fails after that PostgreSQL commit, a Kafka redelivery can be treated as a duplicate and skipped. This can leave an analytics event missing even though the operational delivery state is correct.
2. **Webhook parent status:** the provider webhook updates the individual delivery and emits an analytics event, but does not call the worker's parent-notification status aggregation helper. For EMAIL/SMS, inspect delivery rows/counts rather than assuming `notifications.status` is always the latest aggregate.
3. **Lifecycle log durability:** lifecycle persistence is best effort by design; a PostgreSQL logging failure is written to container logs and does not block delivery. Existing container stdout history is not automatically backfilled into the PostgreSQL lifecycle table.
4. **Payload privacy:** request examples use synthetic data. Production notification bodies and recipient contact details may be sensitive; avoid copying real payloads into tickets or public logs.

## 7. Tracking queries

Replace the sample ID with the `tracking_id` returned by the create API:

```bash
TRACKING_ID=notif-a1b2c3d4e5f6

# Operational notification and delivery state
curl "http://localhost:8000/api/v1/notifications/$TRACKING_ID"
curl "http://localhost:8000/api/v1/notifications/$TRACKING_ID/deliveries"

# Persisted service lifecycle records
docker exec notif-postgres psql -U notif_user -d notifications -c \
  "SELECT created_at, service_name, event_name, details FROM notification_lifecycle_logs WHERE tracking_id='$TRACKING_ID' ORDER BY created_at, log_id;"

# Analytics delivery events (notification_id is the tracking ID)
docker exec notif-clickhouse clickhouse-client --database notifications_analytics --query \
  "SELECT event_time, event_type, delivery_id, modality, provider_id, error_code FROM delivery_events WHERE notification_id='$TRACKING_ID' ORDER BY event_time;"
```

The same lifecycle and event views are available in the **Notification Lifecycle** section of the Monitoring Dashboard at `http://localhost:8085`.
