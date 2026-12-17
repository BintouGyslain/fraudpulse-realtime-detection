"""PostgreSQL schema management, recent-window lookup, and idempotent upserts."""
from __future__ import annotations

import os
from datetime import datetime
from typing import Iterable

import psycopg2
from psycopg2.extras import execute_values


def get_connection():
    """Open a PostgreSQL connection using environment configuration."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "frauddb"),
        user=os.getenv("POSTGRES_USER", "fraud"),
        password=os.getenv("POSTGRES_PASSWORD", "fraud"),
    )


def ensure_schema(conn) -> None:
    """Create tables/indexes if missing and safely migrate legacy columns without unnecessary locks."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = 'transactions';
            """
        )
        existing_cols = {row[0] for row in cur.fetchall()}

        if not existing_cols:
            cur.execute(
                """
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
                """
            )
        else:
            if "device_id" not in existing_cols:
                cur.execute("ALTER TABLE transactions ADD COLUMN device_id TEXT NOT NULL DEFAULT 'unknown';")
            if "risk_reasons" not in existing_cols:
                cur.execute("ALTER TABLE transactions ADD COLUMN risk_reasons TEXT[] NOT NULL DEFAULT '{}';")
            if "risk_reasons_json" in existing_cols:
                cur.execute(
                    """
                    SELECT is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = 'transactions' AND column_name = 'risk_reasons_json';
                    """
                )
                nullable_row = cur.fetchone()
                if nullable_row and nullable_row[0] == "NO":
                    cur.execute("ALTER TABLE transactions ALTER COLUMN risk_reasons_json DROP NOT NULL;")
                cur.execute(
                    """
                    UPDATE transactions
                    SET risk_reasons = ARRAY(
                        SELECT jsonb_array_elements_text(risk_reasons_json::jsonb)
                    )
                    WHERE risk_reasons = '{}' AND risk_reasons_json IS NOT NULL;
                    """
                )

        cur.execute("SELECT to_regclass('public.rejected_events');")
        if cur.fetchone()[0] is None:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS rejected_events (
                    id BIGSERIAL PRIMARY KEY,
                    raw_value TEXT,
                    rejection_reason TEXT NOT NULL,
                    kafka_partition INTEGER,
                    kafka_offset BIGINT,
                    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
    conn.commit()


def fetch_recent_customer_events(
    conn,
    customer_ids: list[str],
    window_start: datetime,
    window_end: datetime,
) -> list[tuple[str, str, datetime]]:
    """Fetch (customer_id, transaction_id, event_time) within [window_start, window_end]."""
    if not customer_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT customer_id, transaction_id, event_time
            FROM transactions
            WHERE customer_id = ANY(%s)
              AND event_time >= %s
              AND event_time <= %s
            """,
            (customer_ids, window_start, window_end),
        )
        return cur.fetchall()


def upsert_transactions(conn, rows: Iterable[tuple]) -> int:
    """Idempotently upsert scored transactions keyed by transaction_id."""
    row_list = list(rows)
    if not row_list:
        return 0
    sql = """
        INSERT INTO transactions (
            transaction_id, customer_id, device_id, event_time, amount,
            currency, channel, merchant_id, country, usual_country,
            risk_score, is_suspicious, risk_reasons
        ) VALUES %s
        ON CONFLICT (transaction_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            device_id = EXCLUDED.device_id,
            event_time = EXCLUDED.event_time,
            amount = EXCLUDED.amount,
            currency = EXCLUDED.currency,
            channel = EXCLUDED.channel,
            merchant_id = EXCLUDED.merchant_id,
            country = EXCLUDED.country,
            usual_country = EXCLUDED.usual_country,
            risk_score = EXCLUDED.risk_score,
            is_suspicious = EXCLUDED.is_suspicious,
            risk_reasons = EXCLUDED.risk_reasons;
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, row_list, page_size=500)
    conn.commit()
    return len(row_list)


def insert_rejected_events(conn, rows: Iterable[tuple]) -> int:
    """Persist rejected/invalid raw Kafka payloads for auditability."""
    row_list = list(rows)
    if not row_list:
        return 0
    sql = """
        INSERT INTO rejected_events (
            raw_value, rejection_reason, kafka_partition, kafka_offset
        ) VALUES %s;
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, row_list, page_size=200)
    conn.commit()
    return len(row_list)
