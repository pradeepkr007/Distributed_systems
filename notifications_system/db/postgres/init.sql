-- PostgreSQL Initialization Schema & Seed Data
-- Grounded in Notification-System-Mock-OpenAI.md

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    user_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL REFERENCES tenants(tenant_id),
    full_name VARCHAR(128) NOT NULL,
    email VARCHAR(256),
    phone VARCHAR(64),
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    segment VARCHAR(64) NOT NULL DEFAULT 'active-customers',
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_preferences (
    tenant_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    categories JSONB NOT NULL,
    fallback_policy VARCHAR(32) DEFAULT 'NONE',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (tenant_id, user_id)
);

CREATE TABLE IF NOT EXISTS user_dnd_schedule (
    schedule_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tenant_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    days_of_week JSONB NOT NULL,
    start_time VARCHAR(8) NOT NULL,
    end_time VARCHAR(8) NOT NULL,
    modalities JSONB NOT NULL DEFAULT '["EMAIL","SMS","IN_APP"]',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS templates (
    template_id VARCHAR(128) PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    name VARCHAR(128) NOT NULL,
    category VARCHAR(64) NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    subject_template TEXT NOT NULL,
    body_template TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS channel_providers (
    provider_id VARCHAR(64) PRIMARY KEY,
    modality VARCHAR(32) NOT NULL,
    provider_name VARCHAR(128) NOT NULL,
    endpoint VARCHAR(512) NOT NULL,
    rate_limit_per_second INTEGER NOT NULL DEFAULT 500,
    timeout_ms INTEGER NOT NULL DEFAULT 3000,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS campaigns (
    campaign_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    campaign_name VARCHAR(256) NOT NULL,
    priority SMALLINT NOT NULL DEFAULT 3,
    category VARCHAR(64) NOT NULL DEFAULT 'MARKETING',
    template_id VARCHAR(128),
    variables JSONB NOT NULL DEFAULT '{}',
    allowed_modalities JSONB NOT NULL DEFAULT '["EMAIL","IN_APP"]',
    audience JSONB NOT NULL DEFAULT '{}',
    status VARCHAR(32) NOT NULL DEFAULT 'CREATED',
    scheduled_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ NOT NULL,
    retry_policy JSONB NOT NULL DEFAULT '{"max_attempts":3,"initial_delay_seconds":5,"multiplier":2,"max_delay_seconds":60,"jitter_percentage":20}',
    throttling JSONB NOT NULL DEFAULT '{"max_deliveries_per_second":1000}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS campaign_partitions (
    campaign_id VARCHAR(64) NOT NULL,
    partition_id INTEGER NOT NULL,
    total_recipients BIGINT NOT NULL DEFAULT 0,
    processed_recipients BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    checkpoint VARCHAR(256),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (campaign_id, partition_id)
);

CREATE TABLE IF NOT EXISTS notifications (
    notification_id VARCHAR(64) PRIMARY KEY,
    tenant_id VARCHAR(64) NOT NULL,
    campaign_id VARCHAR(64),
    idempotency_key VARCHAR(128),
    notification_type VARCHAR(32) NOT NULL DEFAULT 'TRANSACTIONAL',
    category VARCHAR(64) NOT NULL DEFAULT 'ORDER_UPDATE',
    priority SMALLINT NOT NULL DEFAULT 1,
    template_id VARCHAR(128),
    template_version INTEGER DEFAULT 1,
    payload JSONB NOT NULL DEFAULT '{}',
    recipient_type VARCHAR(32) NOT NULL DEFAULT 'INDIVIDUAL',
    recipients JSONB NOT NULL DEFAULT '[]',
    allowed_modalities JSONB NOT NULL DEFAULT '["EMAIL","SMS","IN_APP"]',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    scheduled_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ NOT NULL,
    max_retries SMALLINT NOT NULL DEFAULT 3,
    retry_policy JSONB NOT NULL DEFAULT '{"max_attempts":3,"initial_delay_seconds":5,"multiplier":2,"max_delay_seconds":60,"jitter_percentage":20}',
    status VARCHAR(32) NOT NULL DEFAULT 'ACCEPTED',
    created_by VARCHAR(128) DEFAULT 'admin',
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    event_version BIGINT NOT NULL DEFAULT 1,
    partition_key VARCHAR(256) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING'
);
CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbox_events(status, created_at);

CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id VARCHAR(64) PRIMARY KEY,
    notification_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    campaign_id VARCHAR(64),
    user_id VARCHAR(64) NOT NULL,
    modality VARCHAR(32) NOT NULL,
    provider_id VARCHAR(64),
    priority SMALLINT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempt_count SMALLINT NOT NULL DEFAULT 0,
    max_retries SMALLINT NOT NULL DEFAULT 3,
    retry_policy JSONB NOT NULL DEFAULT '{}',
    preference_version BIGINT DEFAULT 1,
    subject TEXT,
    body TEXT,
    recipient_contact VARCHAR(256),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    provider_message_id VARCHAR(256),
    lease_owner VARCHAR(128),
    lease_expires_at TIMESTAMPTZ,
    last_error VARCHAR(256),
    delivered_at TIMESTAMPTZ,
    read_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_deliveries_notif ON deliveries(notification_id);
CREATE INDEX IF NOT EXISTS idx_deliveries_user ON deliveries(tenant_id, user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_deliveries_sched ON deliveries(status, priority, next_attempt_at);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    delivery_id VARCHAR(64) NOT NULL,
    attempt_number INTEGER NOT NULL,
    provider_id VARCHAR(64),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    status VARCHAR(32) NOT NULL,
    provider_response_code VARCHAR(64),
    provider_error_code VARCHAR(128),
    error_message TEXT,
    idempotency_key VARCHAR(256),
    PRIMARY KEY (delivery_id, attempt_number)
);

CREATE TABLE IF NOT EXISTS inapp_inbox (
    delivery_id VARCHAR(64) PRIMARY KEY,
    notification_id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    priority SMALLINT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'DELIVERED',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivered_at TIMESTAMPTZ,
    read_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_inapp_user ON inapp_inbox(user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(128) PRIMARY KEY,
    consumer_name VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS notification_lifecycle_logs (
    log_id BIGSERIAL PRIMARY KEY,
    tracking_id VARCHAR(128) NOT NULL,
    service_name VARCHAR(128) NOT NULL,
    event_name VARCHAR(128) NOT NULL,
    details JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_notification_lifecycle_tracking_time
    ON notification_lifecycle_logs (tracking_id, created_at, log_id);

-- ============================================================================
-- SEED DATA: Tenant, Templates, Providers, and Pre-Seeded Users
-- ============================================================================

INSERT INTO tenants (tenant_id, name, status)
VALUES ('tenant-101', 'Acme Global Commerce', 'ACTIVE')
ON CONFLICT (tenant_id) DO NOTHING;

INSERT INTO templates (template_id, tenant_id, name, category, version, subject_template, body_template) VALUES
('order-confirmation-v2', 'tenant-101', 'Order Confirmation', 'ORDER_UPDATE', 2,
 'Order {{order_id}} Confirmed',
 'Hi {{user_name}}, your order {{order_id}} for {{amount}} {{currency}} has been confirmed!'),
('security-alert-v1', 'tenant-101', 'Security Alert', 'SECURITY', 1,
 'Security Alert: {{incident_id}}',
 'URGENT for {{user_name}}: {{description}} (Incident {{incident_id}}). Please verify immediately.'),
('black-friday-v1', 'tenant-101', 'Black Friday Sale', 'MARKETING', 1,
 'Black Friday {{discount}} Off!',
 'Hey {{user_name}}, enjoy {{discount}} off everything until {{valid_until}}!'),
('system-maintenance-v1', 'tenant-101', 'System Maintenance', 'TRANSACTIONAL', 1,
 'Scheduled Maintenance Notice',
 'Hello {{user_name}}, scheduled maintenance will occur at {{window}}.')
ON CONFLICT (template_id) DO NOTHING;

INSERT INTO channel_providers (provider_id, modality, provider_name, endpoint, rate_limit_per_second, timeout_ms, enabled) VALUES
('email-provider-01', 'EMAIL', 'MockSMTP / SendGrid Sim', 'http://email-receiver:8091/api/send', 500, 3000, TRUE),
('sms-provider-01', 'SMS', 'MockTwilio SMS Sim', 'http://sms-receiver:8092/api/send', 300, 3000, TRUE),
('inapp-provider-01', 'IN_APP', 'In-App Push & Inbox Gateway', 'http://inapp-receiver:8093/api/send', 1000, 2000, TRUE)
ON CONFLICT (provider_id) DO NOTHING;

-- Pre-seeded users across timezones & segments
INSERT INTO users (user_id, tenant_id, full_name, email, phone, timezone, segment, status) VALUES
('user-5001', 'tenant-101', 'Aarav Sharma', 'aarav.sharma@example.com', '+919876543210', 'Asia/Kolkata', 'active-customers', 'ACTIVE'),
('user-5002', 'tenant-101', 'Maya Lin', 'maya.lin@example.com', '+14155550102', 'America/Los_Angeles', 'active-customers', 'ACTIVE'),
('user-5003', 'tenant-101', 'Liam OConnor', 'liam.oconnor@example.com', '+447700900103', 'Europe/London', 'active-customers', 'ACTIVE'),
('user-5004', 'tenant-101', 'Sofia Martinez', 'sofia.martinez@example.com', '+12125550104', 'America/New_York', 'vip-customers', 'ACTIVE'),
('user-5005', 'tenant-101', 'Kenji Takahashi', 'kenji.takahashi@example.com', '+819012345678', 'Asia/Tokyo', 'vip-customers', 'ACTIVE'),
('user-5006', 'tenant-101', 'Priya Patel', 'priya.patel@example.com', '+919811122233', 'Asia/Kolkata', 'active-customers', 'ACTIVE'),
('user-5007', 'tenant-101', 'Noah Brooks (No SMS)', 'noah.brooks@example.com', NULL, 'America/Chicago', 'active-customers', 'ACTIVE'),
('user-5008', 'tenant-101', 'Elena Rostova (Invalid Contact)', 'invalid-email-no-domain', 'INVALID_PHONE', 'Europe/Berlin', 'active-customers', 'ACTIVE')
ON CONFLICT (user_id) DO NOTHING;

-- User Preferences (category-level per modality)
INSERT INTO user_preferences (tenant_id, user_id, categories, version) VALUES
('tenant-101', 'user-5001', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":false,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":false,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":false,"IN_APP":false}}', 1),
('tenant-101', 'user-5002', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":true,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":true,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":true,"IN_APP":true}}', 1),
('tenant-101', 'user-5003', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":false,"SMS":false,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":false,"IN_APP":true},"MARKETING":{"EMAIL":false,"SMS":false,"IN_APP":false}}', 1),
('tenant-101', 'user-5004', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":true,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":true,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":false,"IN_APP":true}}', 1),
('tenant-101', 'user-5005', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":false,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":false,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":false,"IN_APP":true}}', 1),
('tenant-101', 'user-5006', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":true,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":true,"IN_APP":true},"MARKETING":{"EMAIL":false,"SMS":false,"IN_APP":true}}', 1),
('tenant-101', 'user-5007', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":true,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":true,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":true,"IN_APP":true}}', 1),
('tenant-101', 'user-5008', '{"SECURITY":{"EMAIL":true,"SMS":true,"IN_APP":true},"TRANSACTIONAL":{"EMAIL":true,"SMS":true,"IN_APP":true},"ORDER_UPDATE":{"EMAIL":true,"SMS":true,"IN_APP":true},"MARKETING":{"EMAIL":true,"SMS":true,"IN_APP":true}}', 1)
ON CONFLICT (tenant_id, user_id) DO NOTHING;

-- Pre-seeded DND schedules (user-5001 has 22:00-08:00 Asia/Kolkata; user-5006 has disabled DND by default)
INSERT INTO user_dnd_schedule (schedule_id, tenant_id, user_id, timezone, days_of_week, start_time, end_time, modalities, enabled) VALUES
('11111111-1111-1111-1111-111111115001', 'tenant-101', 'user-5001', 'Asia/Kolkata', '["MON","TUE","WED","THU","FRI","SAT","SUN"]', '22:00', '08:00', '["EMAIL","SMS","IN_APP"]', TRUE),
('11111111-1111-1111-1111-111111115003', 'tenant-101', 'user-5003', 'Europe/London', '["MON","TUE","WED","THU","FRI"]', '23:00', '07:00', '["EMAIL","SMS","IN_APP"]', TRUE)
ON CONFLICT (schedule_id) DO NOTHING;
