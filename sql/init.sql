CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    device_id TEXT NOT NULL DEFAULT 'unknown',
    event_time TIMESTAMPTZ NOT NULL,
    amount DOUBLE PRECISION NOT NULL,
    currency TEXT NOT NULL,
    channel TEXT NOT NULL,
    merchant_id TEXT NOT NULL,
    country TEXT NOT NULL,
    usual_country TEXT NOT NULL,
    risk_score INTEGER NOT NULL,
    is_suspicious BOOLEAN NOT NULL,
    risk_reasons TEXT[] NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_transactions_event_time ON transactions (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_transactions_suspicious ON transactions (is_suspicious) WHERE is_suspicious;
CREATE INDEX IF NOT EXISTS idx_transactions_customer_event_time ON transactions (customer_id, event_time DESC);

CREATE TABLE IF NOT EXISTS rejected_events (
    id BIGSERIAL PRIMARY KEY,
    raw_value TEXT,
    rejection_reason TEXT NOT NULL,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
