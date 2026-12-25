from __future__ import annotations

import os
import re
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, AsyncGenerator

from fastapi import FastAPI, Header, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from services.db import connect, initialize_database


DEFAULT_DATABASE_PATH = Path(os.environ.get("PAYMENT_DB_PATH", "data/payments.sqlite3"))


class PaymentRequest(BaseModel):
    amount_minor: int = Field(gt=0, le=100_000_000)
    currency: str = Field(min_length=3, max_length=3)

    @field_validator("currency")
    @classmethod
    def currency_must_be_iso_format(cls, value: str) -> str:
        normalized = value.upper()
        if not re.fullmatch(r"[A-Z]{3}", normalized):
            raise ValueError("currency must be a three-letter code")
        return normalized


class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    amount_minor: int
    currency: str
    status: str
    created_at: float
    updated_at: float
    provider_reference: str | None = None


class PaymentEventResponse(BaseModel):
    status: str
    occurred_at: float
    detail: str | None = None


def create_app(database_path: str | Path = DEFAULT_DATABASE_PATH) -> FastAPI:
    resolved_database_path = Path(database_path)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
        initialize_database(resolved_database_path)
        yield

    app = FastAPI(
        title="Sentinel Payments",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.database_path = resolved_database_path

    @app.get("/health/live")
    def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready")
    def readiness() -> dict[str, str]:
        try:
            with connect(app.state.database_path) as connection:
                connection.execute("SELECT 1").fetchone()
        except sqlite3.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="database is unavailable",
            ) from error
        return {"status": "ready"}

    @app.post(
        "/payments",
        response_model=PaymentResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def submit_payment(
        request: PaymentRequest,
        response: Response,
        idempotency_key: Annotated[
            str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
        ],
    ) -> PaymentResponse:
        key = idempotency_key.strip()
        if not key:
            raise HTTPException(status_code=422, detail="Idempotency-Key cannot be blank")

        now = time.time()
        payment_id = str(uuid.uuid4())
        try:
            with connect(app.state.database_path) as connection:
                connection.execute("BEGIN IMMEDIATE")
                existing = connection.execute(
                    "SELECT * FROM payments WHERE idempotency_key = ?",
                    (key,),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["amount_minor"] != request.amount_minor
                        or existing["currency"] != request.currency
                    ):
                        connection.rollback()
                        raise HTTPException(
                            status_code=status.HTTP_409_CONFLICT,
                            detail="Idempotency-Key was already used with different payment details",
                        )
                    connection.commit()
                    response.status_code = (
                        status.HTTP_202_ACCEPTED
                        if existing["status"] == "pending"
                        else status.HTTP_200_OK
                    )
                    return PaymentResponse(**dict(existing))

                connection.execute(
                    """
                    INSERT INTO payments (
                        id, idempotency_key, amount_minor, currency, status,
                        created_at, updated_at, next_attempt_at
                    ) VALUES (?, ?, ?, ?, 'pending', ?, ?, ?)
                    """,
                    (
                        payment_id,
                        key,
                        request.amount_minor,
                        request.currency,
                        now,
                        now,
                        now,
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO payment_events (payment_id, status, occurred_at, detail)
                    VALUES (?, 'pending', ?, 'payment accepted')
                    """,
                    (payment_id, now),
                )
                payment = connection.execute(
                    "SELECT * FROM payments WHERE id = ?",
                    (payment_id,),
                ).fetchone()
                connection.commit()
        except sqlite3.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="could not save payment",
            ) from error

        return PaymentResponse(**dict(payment))

    @app.get("/payments/{payment_id}", response_model=PaymentResponse)
    def get_payment(payment_id: str) -> PaymentResponse:
        with connect(app.state.database_path) as connection:
            payment = connection.execute(
                "SELECT * FROM payments WHERE id = ?",
                (payment_id,),
            ).fetchone()
        if payment is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="payment not found")
        return PaymentResponse(**dict(payment))

    @app.get(
        "/payments/{payment_id}/events",
        response_model=list[PaymentEventResponse],
    )
    def get_payment_events(payment_id: str) -> list[PaymentEventResponse]:
        with connect(app.state.database_path) as connection:
            exists = connection.execute(
                "SELECT 1 FROM payments WHERE id = ?",
                (payment_id,),
            ).fetchone()
            if exists is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="payment not found",
                )
            events = connection.execute(
                """
                SELECT status, occurred_at, detail
                FROM payment_events
                WHERE payment_id = ?
                ORDER BY id
                """,
                (payment_id,),
            ).fetchall()
        return [PaymentEventResponse(**dict(event)) for event in events]

    return app


app = create_app()
