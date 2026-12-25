from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from services.api.main import create_app
from services.db import connect, initialize_database
from services.provider.mock import MockProvider, ProviderMode
from services.worker.main import CircuitBreaker, WorkerSettings, process_one, reconcile_once


class PaymentSystemTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.temp_dir.name) / "payments.sqlite3"
        initialize_database(self.database_path)
        self.client = TestClient(create_app(self.database_path))
        self.client.__enter__()

    def tearDown(self) -> None:
        self.client.__exit__(None, None, None)
        self.temp_dir.cleanup()

    def submit(self, key: str = "order-1") -> dict[str, object]:
        response = self.client.post(
            "/payments",
            headers={"Idempotency-Key": key},
            json={"amount_minor": 1250, "currency": "usd"},
        )
        self.assertEqual(response.status_code, 202)
        return response.json()

    def test_idempotent_request_returns_original_payment(self) -> None:
        first = self.submit()
        second = self.submit()
        self.assertEqual(first["id"], second["id"])

        mismatch = self.client.post(
            "/payments",
            headers={"Idempotency-Key": "order-1"},
            json={"amount_minor": 1300, "currency": "USD"},
        )
        self.assertEqual(mismatch.status_code, 409)

        with connect(self.database_path) as connection:
            count = connection.execute("SELECT COUNT(*) FROM payments").fetchone()[0]
        self.assertEqual(count, 1)

    def test_worker_completes_payment_and_persists_state_history(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_path, mode=ProviderMode.SUCCESS)

        processed = process_one(
            self.database_path,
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
        provider = MockProvider(self.database_path, mode=ProviderMode.TIMEOUT_AFTER_CHARGE)
        breaker = CircuitBreaker()

        self.assertTrue(process_one(self.database_path, provider, breaker, settings))
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "pending",
        )
        provider_after_restart = MockProvider(
            self.database_path,
            mode=ProviderMode.TIMEOUT_AFTER_CHARGE,
        )
        self.assertTrue(
            process_one(self.database_path, provider_after_restart, breaker, settings)
        )
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "succeeded",
        )
        with connect(self.database_path) as connection:
            charges = connection.execute(
                "SELECT COUNT(*) FROM mock_provider_results"
            ).fetchone()[0]
        self.assertEqual(charges, 1)

    def test_reconciliation_finds_provider_charge_after_retry_exhaustion(self) -> None:
        payment = self.submit()
        settings = WorkerSettings(
            max_attempts=1,
            retry_base_seconds=0,
            retry_max_seconds=0,
            reconciliation_interval_seconds=0,
        )
        provider = MockProvider(self.database_path, mode=ProviderMode.TIMEOUT_AFTER_CHARGE)
        process_one(self.database_path, provider, CircuitBreaker(), settings)

        reconciled = reconcile_once(self.database_path, provider, settings)

        self.assertEqual(reconciled, 1)
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "succeeded",
        )

    def test_provider_decline_is_terminal_failed_state(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_path, mode=ProviderMode.DECLINE)
        process_one(self.database_path, provider, CircuitBreaker())

        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "failed",
        )
        events = self.client.get(f"/payments/{payment['id']}/events").json()
        self.assertEqual([event["status"] for event in events], ["pending", "failed"])

    def test_transient_error_schedules_exponential_backoff(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_path, mode=ProviderMode.UNAVAILABLE)
        settings = WorkerSettings(retry_base_seconds=2, retry_max_seconds=5)
        before = time.time()

        process_one(
            self.database_path,
            provider,
            CircuitBreaker(failure_threshold=5),
            settings,
        )

        with connect(self.database_path) as connection:
            row = connection.execute(
                "SELECT attempts, next_attempt_at, last_error FROM payments WHERE id = ?",
                (payment["id"],),
            ).fetchone()
        self.assertEqual(row["attempts"], 1)
        self.assertGreaterEqual(row["next_attempt_at"], before + 2)
        self.assertIn("unavailable", row["last_error"])

    def test_circuit_breaker_opens_after_repeated_transient_failures(self) -> None:
        payment = self.submit()
        provider = MockProvider(self.database_path, mode=ProviderMode.UNAVAILABLE)
        breaker = CircuitBreaker(failure_threshold=1, reset_seconds=60)
        settings = WorkerSettings(retry_base_seconds=0, retry_max_seconds=0)

        self.assertTrue(process_one(self.database_path, provider, breaker, settings))
        self.assertEqual(breaker.state, "open")
        self.assertFalse(process_one(self.database_path, provider, breaker, settings))
        self.assertEqual(
            self.client.get(f"/payments/{payment['id']}").json()["status"],
            "pending",
        )

    def test_idle_worker_does_not_consume_half_open_probe(self) -> None:
        breaker = CircuitBreaker()
        breaker.open_until = time.monotonic() - 1
        provider = MockProvider(self.database_path)

        self.assertFalse(process_one(self.database_path, provider, breaker))
        self.assertTrue(breaker.allow_request())


if __name__ == "__main__":
    unittest.main()
