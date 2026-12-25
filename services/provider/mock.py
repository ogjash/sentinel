from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from services.db import connect


class ProviderMode(StrEnum):
    SUCCESS = "success"
    DECLINE = "decline"
    TIMEOUT_BEFORE_CHARGE = "timeout-before-charge"
    TIMEOUT_AFTER_CHARGE = "timeout-after-charge"
    UNAVAILABLE = "unavailable"
    SLOW = "slow"


class ProviderError(Exception):
    pass


class ProviderTimeout(ProviderError):
    pass


class ProviderUnavailable(ProviderError):
    pass


@dataclass(frozen=True)
class ProviderResult:
    outcome: str
    reference: str


class MockProvider:
    def __init__(
        self,
        database_path: str | Path,
        mode: ProviderMode | str | None = None,
        delay_seconds: float | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        self.database_path = Path(database_path)
        self.mode = ProviderMode(mode or os.environ.get("MOCK_PROVIDER_MODE", "success"))
        self.delay_seconds = (
            delay_seconds
            if delay_seconds is not None
            else float(os.environ.get("MOCK_PROVIDER_DELAY_SECONDS", "2"))
        )
        self.timeout_seconds = (
            timeout_seconds
            if timeout_seconds is not None
            else float(os.environ.get("PROVIDER_TIMEOUT_SECONDS", "1"))
        )
        if self.delay_seconds < 0 or self.timeout_seconds <= 0:
            raise ValueError("provider delay must be non-negative and timeout must be positive")

    def charge(
        self,
        idempotency_key: str,
        amount_minor: int,
        currency: str,
    ) -> ProviderResult:
        if amount_minor <= 0 or len(currency) != 3 or not currency.isalpha():
            raise ValueError("provider requires a positive amount and three-letter currency")
        existing = self.lookup(idempotency_key)
        if existing is not None:
            return existing

        if self.mode is ProviderMode.TIMEOUT_BEFORE_CHARGE:
            time.sleep(self.timeout_seconds)
            raise ProviderTimeout("mock provider timed out before processing the charge")
        if self.mode is ProviderMode.UNAVAILABLE:
            raise ProviderUnavailable("mock provider is unavailable")
        if self.mode is ProviderMode.SLOW:
            if self.delay_seconds > self.timeout_seconds:
                time.sleep(self.timeout_seconds)
                raise ProviderTimeout("mock provider response exceeded its timeout")
            time.sleep(self.delay_seconds)

        outcome = (
            "declined" if self.mode is ProviderMode.DECLINE else "succeeded"
        )
        result = ProviderResult(outcome=outcome, reference=f"mock_{uuid.uuid4().hex}")
        result = self._save_result(idempotency_key, result)

        if self.mode is ProviderMode.TIMEOUT_AFTER_CHARGE:
            raise ProviderTimeout("mock provider timed out after processing the charge")
        return result

    def lookup(self, idempotency_key: str) -> ProviderResult | None:
        with connect(self.database_path) as connection:
            row = connection.execute(
                """
                SELECT outcome, provider_reference
                FROM mock_provider_results
                WHERE idempotency_key = ?
                """,
                (idempotency_key,),
            ).fetchone()
        if row is None:
            return None
        return ProviderResult(outcome=row["outcome"], reference=row["provider_reference"])

    def _save_result(self, idempotency_key: str, result: ProviderResult) -> ProviderResult:
        with connect(self.database_path) as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """
                INSERT OR IGNORE INTO mock_provider_results (
                    idempotency_key, outcome, provider_reference, processed_at
                ) VALUES (?, ?, ?, ?)
                """,
                (idempotency_key, result.outcome, result.reference, time.time()),
            )
            stored = connection.execute(
                """
                SELECT outcome, provider_reference
                FROM mock_provider_results
                WHERE idempotency_key = ?
                """,
                (idempotency_key,),
            ).fetchone()
            connection.commit()
        if stored is None:
            raise RuntimeError("mock provider result was not persisted")
        return ProviderResult(stored["outcome"], stored["provider_reference"])

