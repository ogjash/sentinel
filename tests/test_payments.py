from __future__ import annotations

import os
import time
import unittest
import uuid

import psycopg
from fastapi.testclient import TestClient
from psycopg.conninfo import make_conninfo
from psycopg.sql import Identifier, SQL

from services.api.main import create_app
from services.db import DEFAULT_DATABASE_URL, connect, initialize_database
from services.provider.mock import MockProvider, ProviderMode
from services.worker.main import (
    CircuitBreaker,
    WorkerSettings,
    _claim_payment,
    process_one,
    reconcile_once,
)


class PaymentSystemTests(unittest.TestCase):
    def setUp(self) -> None:
        self.admin_database_url = os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
        self.schema = f"test_{uuid.uuid4().hex}"
        with psycopg.connect(self.admin_database_url, autocommit=True) as connection:
            connection.execute(
                SQL("CREATE SCHEMA {}").format(Identifier(self.schema))
            )
        self.database_url = make_conninfo(
            self.admin_database_url,
            options=f"-c search_path={self.schema}",
        )
        initialize_database(self.database_url)
        self.client = TestClient(create_app(self.database_url))
        self.client.__enter__()
        self.key_prefix = uuid.uuid4().hex

    def tearDown(self) -> None:
        self.client.__exit__(None, None, None)
        with psycopg.connect(self.admin_database_url, autocommit=True) as connection:
            connection.execute(
                SQL("DROP SCHEMA {} CASCADE").format(Identifier(self.schema))
            )

    def submit(self, key: str = "order-1") -> dict[str, object]:
        idempotency_key = f"{self.key_prefix}-{key}"
        response = self.client.post(
            "/payments",
            headers={"Idempotency-Key": idempotency_key},
            json={"amount_minor": 1250, "currency": "usd"},
        )
        self.assertEqual(response.status_code, 202)
        return response.json()

    def test_idempotent_request_returns_original_payment(self) -> None:
        first = self.submit()
        second = self.submit()
        self.assertEqual(first["id"], second["id"])

        idempotency_key = f"{self.key_prefix}-order-1"
        mismatch = self.client.post(
            "/payments",
            headers={"Idempotency-Key": idempotency_key},
            json={"amount_minor": 1300, "currency": "USD"},
        )
        self.assertEqual(mismatch.status_code, 409)

        with connect(self.database_url) as connection:
            count = connection.execute(
                "SELECT COUNT(*) AS count FROM payments WHERE idempotency_key = %s",
                (idempotency_key,),
            ).fetchone()["count"]
        self.assertEqual(count, 1)

    def test_worker_completes_payment_and_persists_state_history(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_url, mode=ProviderMode.SUCCESS)

        processed = process_one(
            self.database_url,
            provider,
            CircuitBreaker(),
        )

        self.assertTrue(processed)
        current = self.client.get(f"/payments/{payment['id']}").json()
        events = self.client.get(f"/payments/{payment['id']}/events").json()
        self.assertEqual(current["status"], "succeeded")
        self.assertEqual([event["status"] for event in events], ["pending", "succeeded"])

    def test_ambiguous_provider_timeout_is_safe_to_retry(self) -> None:
        payment = self.submit()
        settings = WorkerSettings(
            retry_base_seconds=0,
            retry_max_seconds=0,
            reconciliation_interval_seconds=0,
        )
        provider = MockProvider(self.database_url, mode=ProviderMode.TIMEOUT_AFTER_CHARGE)
        breaker = CircuitBreaker()

        self.assertTrue(process_one(self.database_url, provider, breaker, settings))
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "pending",
        )
        provider_after_restart = MockProvider(
            self.database_url,
            mode=ProviderMode.TIMEOUT_AFTER_CHARGE,
        )
        self.assertTrue(
            process_one(self.database_url, provider_after_restart, breaker, settings)
        )
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "succeeded",
        )
        with connect(self.database_url) as connection:
            charges = connection.execute(
                """
                SELECT COUNT(*) AS count FROM mock_provider_results
                WHERE idempotency_key = %s
                """,
                (payment["id"],),
            ).fetchone()["count"]
        self.assertEqual(charges, 1)

    def test_reconciliation_finds_provider_charge_after_retry_exhaustion(self) -> None:
        payment = self.submit()
        settings = WorkerSettings(
            max_attempts=1,
            retry_base_seconds=0,
            retry_max_seconds=0,
            reconciliation_interval_seconds=0,
        )
        provider = MockProvider(self.database_url, mode=ProviderMode.TIMEOUT_AFTER_CHARGE)
        process_one(self.database_url, provider, CircuitBreaker(), settings)

        reconciled = reconcile_once(self.database_url, provider, settings)

        self.assertEqual(reconciled, 1)
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "succeeded",
        )

    def test_provider_decline_is_terminal_failed_state(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_url, mode=ProviderMode.DECLINE)
        process_one(self.database_url, provider, CircuitBreaker())

        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "failed",
        )
        events = self.client.get(f"/payments/{payment['id']}/events").json()
        self.assertEqual([event["status"] for event in events], ["pending", "failed"])

    def test_transient_error_schedules_exponential_backoff(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_url, mode=ProviderMode.UNAVAILABLE)
        settings = WorkerSettings(retry_base_seconds=2, retry_max_seconds=5)
        before = time.time()

        process_one(
            self.database_url,
            provider,
            CircuitBreaker(failure_threshold=5),
            settings,
        )

        with connect(self.database_url) as connection:
            row = connection.execute(
                "SELECT attempts, next_attempt_at, last_error FROM payments WHERE id = %s",
                (payment["id"],),
            ).fetchone()
        self.assertEqual(row["attempts"], 1)
        self.assertGreaterEqual(row["next_attempt_at"], before + 2)
        self.assertIn("unavailable", row["last_error"])

    def test_circuit_breaker_opens_after_repeated_transient_failures(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_url, mode=ProviderMode.UNAVAILABLE)
        breaker = CircuitBreaker(failure_threshold=1, reset_seconds=60)
        settings = WorkerSettings(retry_base_seconds=0, retry_max_seconds=0)

        self.assertTrue(process_one(self.database_url, provider, breaker, settings))
        self.assertEqual(breaker.state, "open")
        self.assertFalse(process_one(self.database_url, provider, breaker, settings))
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "pending",
        )

    def test_idle_worker_does_not_consume_half_open_probe(self) -> None:
        breaker = CircuitBreaker()
        breaker.open_until = time.monotonic() - 1
        provider = MockProvider(self.database_url)

        self.assertFalse(process_one(self.database_url, provider, breaker))
        self.assertTrue(breaker.allow_request())

    def test_two_workers_claim_different_payments(self) -> None:
        self.submit("first")
        self.submit("second")
        settings = WorkerSettings()

        first = _claim_payment(self.database_url, settings, time.time())
        second = _claim_payment(self.database_url, settings, time.time())

        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertNotEqual(first["id"], second["id"])


if __name__ == "__main__":
    unittest.main()
