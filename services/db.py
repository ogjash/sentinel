from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Generator


SCHEMA = """
CREATE TABLE IF NOT EXISTS payments (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL CHECK (length(currency) = 3),
    status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    lease_until REAL,
    provider_reference TEXT,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS payments_ready
    ON payments (status, next_attempt_at, lease_until);

CREATE TABLE IF NOT EXISTS payment_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payment_id TEXT NOT NULL REFERENCES payments(id),
    status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    occurred_at REAL NOT NULL,
    detail TEXT
);

CREATE INDEX IF NOT EXISTS payment_events_by_payment
    ON payment_events (payment_id, id);

CREATE TABLE IF NOT EXISTS mock_provider_results (
    idempotency_key TEXT PRIMARY KEY,
    outcome TEXT NOT NULL CHECK (outcome IN ('succeeded', 'declined')),
    provider_reference TEXT NOT NULL,
    processed_at REAL NOT NULL
);
"""


@contextmanager
def connect(database_path: str | Path) -> Generator[sqlite3.Connection, None, None]:
    path = Path(database_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=10, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 10000")
    try:
        yield connection
    finally:
        connection.close()


def initialize_database(database_path: str | Path) -> None:
    with connect(database_path) as connection:
        connection.execute("PRAGMA journal_mode = WAL")
        connection.executescript(SCHEMA)
