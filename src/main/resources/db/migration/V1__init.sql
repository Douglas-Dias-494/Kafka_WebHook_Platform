-- Destinos cadastrados pelos clientes (tenants)
CREATE TABLE subscriptions (
    id         UUID PRIMARY KEY,
    tenant_id  TEXT        NOT NULL,
    url        TEXT        NOT NULL,
    secret     TEXT        NOT NULL,
    active     BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_subscriptions_tenant ON subscriptions (tenant_id) WHERE active;

-- Log de auditoria: uma linha por tentativa de entrega
CREATE TABLE delivery_attempts (
    id              BIGSERIAL PRIMARY KEY,
    delivery_id     UUID        NOT NULL,   -- um evento x uma subscription
    event_id        UUID        NOT NULL,
    subscription_id UUID        NOT NULL,
    attempt         INT         NOT NULL,
    outcome         TEXT        NOT NULL,   -- SUCCESS | FAILED_RETRY | FAILED_DLQ | SKIPPED
    http_status     INT,
    error           TEXT,
    duration_ms     BIGINT      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_attempts_event ON delivery_attempts (event_id);
CREATE INDEX idx_attempts_delivery ON delivery_attempts (delivery_id, attempt);
