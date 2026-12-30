from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Generator

import psycopg
from psycopg.rows import dict_row


DEFAULT_DATABASE_URL = (
    "postgresql://sentinel:sentinel_dev_password@localhost:5433/sentinel"
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS payments (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL CHECK (length(currency) = 3),
    status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    created_at DOUBLE PRECISION NOT NULL,
    updated_at DOUBLE PRECISION NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at DOUBLE PRECISION NOT NULL DEFAULT 0,
    lease_until DOUBLE PRECISION,
    provider_reference TEXT,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS payments_ready
    ON payments (status, next_attempt_at, lease_until);

CREATE TABLE IF NOT EXISTS payment_events (
    id BIGSERIAL PRIMARY KEY,
    payment_id TEXT NOT NULL REFERENCES payments(id),
    status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    occurred_at DOUBLE PRECISION NOT NULL,
    detail TEXT
);

CREATE INDEX IF NOT EXISTS payment_events_by_payment
    ON payment_events (payment_id, id);

CREATE TABLE IF NOT EXISTS mock_provider_results (
    idempotency_key TEXT PRIMARY KEY,
    outcome TEXT NOT NULL CHECK (outcome IN ('succeeded', 'declined')),
    provider_reference TEXT NOT NULL,
    processed_at DOUBLE PRECISION NOT NULL
);
"""


@contextmanager
def connect(database_url: str | None = None) -> Generator[psycopg.Connection, None, None]:
    dsn = database_url or os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
    with psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row) as connection:
        yield connection


def initialize_database(database_url: str | None = None) -> None:
    with connect(database_url) as connection:
        connection.execute(SCHEMA)
