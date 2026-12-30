from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass

from services.db import connect, initialize_database
from services.provider.mock import (
    MockProvider,
    ProviderError,
    ProviderResult,
)


LOGGER = logging.getLogger("sentinel.payment_worker")


@dataclass(frozen=True)
class WorkerSettings:
    max_attempts: int = 4
    retry_base_seconds: float = 0.25
    retry_max_seconds: float = 5
    lease_seconds: float = 10
    reconciliation_interval_seconds: float = 5
    circuit_failure_threshold: int = 3
    circuit_reset_seconds: float = 5


class CircuitBreaker:
    def __init__(self, failure_threshold: int = 3, reset_seconds: float = 5) -> None:
        if failure_threshold < 1 or reset_seconds <= 0:
            raise ValueError("circuit breaker threshold and reset time must be positive")
        self.failure_threshold = failure_threshold
        self.reset_seconds = reset_seconds
        self.failures = 0
        self.open_until = 0.0
        self.half_open_probe = False

    @property
    def state(self) -> str:
        if self.open_until > time.monotonic():
            return "open"
        if self.open_until:
            return "half-open"
        return "closed"

    def allow_request(self) -> bool:
        if self.open_until == 0:
            return True
        if time.monotonic() < self.open_until or self.half_open_probe:
            return False
        self.half_open_probe = True
        return True

    def record_success(self) -> None:
        self.failures = 0
        self.open_until = 0
        self.half_open_probe = False

    def record_failure(self) -> None:
        self.failures += 1
        if self.half_open_probe or self.failures >= self.failure_threshold:
            self.open_until = time.monotonic() + self.reset_seconds
            self.half_open_probe = False


def _claim_payment(
    database_url: str | None,
    settings: WorkerSettings,
    now: float,
) -> dict[str, object] | None:
    with connect(database_url) as connection:
        row = connection.execute(
            """
            SELECT * FROM payments
            WHERE status = 'pending'
              AND next_attempt_at <= %s
              AND (lease_until IS NULL OR lease_until <= %s)
            ORDER BY created_at, id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """,
            (now, now),
        ).fetchone()
        if row is None:
            return None

        claimed = connection.execute(
            """
            UPDATE payments
            SET attempts = attempts + 1, lease_until = %s
            WHERE id = %s AND status = 'pending'
            RETURNING *
            """,
            (now + settings.lease_seconds, row["id"]),
        ).fetchone()
        return dict(claimed) if claimed is not None else None


def _release_claim(database_url: str | None, payment_id: str) -> None:
    with connect(database_url) as connection:
        connection.execute(
            """
            UPDATE payments
            SET attempts = GREATEST(attempts - 1, 0), lease_until = NULL
            WHERE id = %s AND status = 'pending'
            """,
            (payment_id,),
        )


def _finish_payment(
    database_url: str | None,
    payment_id: str,
    result: ProviderResult,
) -> None:
    new_status = "succeeded" if result.outcome == "succeeded" else "failed"
    detail = "provider charge completed" if new_status == "succeeded" else "provider declined charge"
    now = time.time()
    with connect(database_url) as connection:
        updated = connection.execute(
            """
            UPDATE payments
            SET status = %s, updated_at = %s, lease_until = NULL,
                provider_reference = %s, last_error = NULL
            WHERE id = %s AND status = 'pending'
            """,
            (new_status, now, result.reference, payment_id),
        )
        if updated.rowcount:
            connection.execute(
                """
                INSERT INTO payment_events (payment_id, status, occurred_at, detail)
                VALUES (%s, %s, %s, %s)
                """,
                (payment_id, new_status, now, detail),
            )


def _schedule_retry(
    database_url: str | None,
    payment_id: str,
    attempts: int,
    error: ProviderError,
    settings: WorkerSettings,
) -> None:
    now = time.time()
    if attempts >= settings.max_attempts:
        delay = settings.reconciliation_interval_seconds
    else:
        delay = min(
            settings.retry_base_seconds * (2 ** (attempts - 1)),
            settings.retry_max_seconds,
        )
    with connect(database_url) as connection:
        connection.execute(
            """
            UPDATE payments
            SET updated_at = %s, next_attempt_at = %s, lease_until = NULL, last_error = %s
            WHERE id = %s AND status = 'pending'
            """,
            (now, now + delay, str(error), payment_id),
        )


def process_one(
    database_url: str | None,
    provider: MockProvider,
    breaker: CircuitBreaker,
    settings: WorkerSettings = WorkerSettings(),
) -> bool:
    payment = _claim_payment(database_url, settings, time.time())
    if payment is None:
        return False
    if not breaker.allow_request():
        _release_claim(database_url, str(payment["id"]))
        return False

    payment_id = str(payment["id"])
    try:
        result = provider.charge(
            idempotency_key=payment_id,
            amount_minor=int(payment["amount_minor"]),
            currency=str(payment["currency"]),
        )
    except ProviderError as error:
        breaker.record_failure()
        LOGGER.warning(
            "Provider attempt failed for payment %s (%s): %s",
            payment_id,
            payment["attempts"],
            error,
        )
        _schedule_retry(
            database_url,
            payment_id,
            int(payment["attempts"]),
            error,
            settings,
        )
    else:
        breaker.record_success()
        _finish_payment(database_url, payment_id, result)
    return True


def reconcile_once(
    database_url: str | None,
    provider: MockProvider,
    settings: WorkerSettings = WorkerSettings(),
) -> int:
    now = time.time()
    with connect(database_url) as connection:
        stuck = connection.execute(
            """
            SELECT id FROM payments
            WHERE status = 'pending'
              AND attempts >= %s
              AND next_attempt_at <= %s
              AND (lease_until IS NULL OR lease_until <= %s)
            ORDER BY updated_at
            """,
            (settings.max_attempts, now, now),
        ).fetchall()

    reconciled = 0
    for row in stuck:
        payment_id = str(row["id"])
        result = provider.lookup(payment_id)
        if result is not None:
            _finish_payment(database_url, payment_id, result)
        else:
            with connect(database_url) as connection:
                connection.execute(
                    """
                    UPDATE payments
                    SET attempts = 0, next_attempt_at = %s, updated_at = %s
                    WHERE id = %s AND status = 'pending'
                    """,
                    (now, now, payment_id),
                )
        reconciled += 1
    return reconciled


def run_worker(
    database_url: str | None,
    provider: MockProvider,
    settings: WorkerSettings = WorkerSettings(),
    poll_interval_seconds: float = 0.2,
) -> None:
    breaker = CircuitBreaker(
        settings.circuit_failure_threshold,
        settings.circuit_reset_seconds,
    )
    last_reconciliation = 0.0
    while True:
        processed = process_one(database_url, provider, breaker, settings)
        now = time.monotonic()
        if now - last_reconciliation >= settings.reconciliation_interval_seconds:
            reconciled = reconcile_once(database_url, provider, settings)
            if reconciled:
                LOGGER.info("Reconciled %s pending payment(s)", reconciled)
            last_reconciliation = now
        if not processed:
            time.sleep(poll_interval_seconds)


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    database_url = os.environ.get("DATABASE_URL")
    initialize_database(database_url)
    provider = MockProvider(database_url)
    LOGGER.info(
        "Starting payment worker (provider mode=%s, breaker=%s)",
        provider.mode,
        "enabled",
    )
    run_worker(database_url, provider)


if __name__ == "__main__":
    main()
