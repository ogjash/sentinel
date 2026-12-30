from __future__ import annotations

import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from typing import Annotated, AsyncGenerator

import psycopg
from fastapi import FastAPI, Header, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from services.db import DEFAULT_DATABASE_URL, connect, initialize_database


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


def create_app(database_url: str | None = None) -> FastAPI:
    resolved_database_url = database_url or os.environ.get(
        "DATABASE_URL",
        DEFAULT_DATABASE_URL,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
        initialize_database(resolved_database_url)
        yield

    app = FastAPI(
        title="Sentinel Payments",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.database_url = resolved_database_url

    @app.get("/health/live")
    def liveness() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health/ready")
    def readiness() -> dict[str, str]:
        try:
            with connect(app.state.database_url) as connection:
                connection.execute("SELECT 1").fetchone()
        except psycopg.Error as error:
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
            with connect(app.state.database_url) as connection:
                payment = connection.execute(
                    """
                    INSERT INTO payments (
                        id, idempotency_key, amount_minor, currency, status,
                        created_at, updated_at, next_attempt_at
                    ) VALUES (%s, %s, %s, %s, 'pending', %s, %s, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    RETURNING *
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
                ).fetchone()

                if payment is None:
                    existing = connection.execute(
                        "SELECT * FROM payments WHERE idempotency_key = %s",
                        (key,),
                    ).fetchone()
                    if existing is None:
                        raise RuntimeError(
                            "payment idempotency conflict without an existing row"
                        )
                    if (
                        existing["amount_minor"] != request.amount_minor
                        or existing["currency"] != request.currency
                    ):
                        raise HTTPException(
                            status_code=status.HTTP_409_CONFLICT,
                            detail="Idempotency-Key was already used with different payment details",
                        )
                    response.status_code = (
                        status.HTTP_202_ACCEPTED
                        if existing["status"] == "pending"
                        else status.HTTP_200_OK
                    )
                    return PaymentResponse(**dict(existing))

                connection.execute(
                    """
                    INSERT INTO payment_events (payment_id, status, occurred_at, detail)
                    VALUES (%s, 'pending', %s, 'payment accepted')
                    """,
                    (payment_id, now),
                )
        except psycopg.Error as error:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="could not save payment",
            ) from error

        return PaymentResponse(**dict(payment))

    @app.get("/payments/{payment_id}", response_model=PaymentResponse)
    def get_payment(payment_id: str) -> PaymentResponse:
        with connect(app.state.database_url) as connection:
            payment = connection.execute(
                "SELECT * FROM payments WHERE id = %s",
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
        with connect(app.state.database_url) as connection:
            exists = connection.execute(
                "SELECT 1 FROM payments WHERE id = %s",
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
                WHERE payment_id = %s
                ORDER BY id
                """,
                (payment_id,),
            ).fetchall()
        return [PaymentEventResponse(**dict(event)) for event in events]

    return app


app = create_app()
