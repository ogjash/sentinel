# Sentinel Payments

A local-only payment-processing demo. It uses a fake provider and SQLite; it does not
process real money or store card details.

## Run locally

In one terminal, start the API:

```bash
uv run fastapi dev services/api/main.py
```

In a second terminal, start the worker:

```bash
uv run python -m services.worker.main
```

The database is created at `data/payments.sqlite3` by default. Override it with
`PAYMENT_DB_PATH`.

Submit a synthetic payment:

```bash
curl -i http://127.0.0.1:8000/payments \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-order-1' \
  -d '{"amount_minor": 1250, "currency": "USD"}'
```

The API responds with `202 Accepted` and a payment ID. Use
`GET /payments/{payment_id}` to check its status, and
`GET /payments/{payment_id}/events` to see its recorded status history.

## Simulate provider behavior

Set `MOCK_PROVIDER_MODE` in the worker's environment before starting it:

- `success` (default)
- `decline`
- `timeout-before-charge`
- `timeout-after-charge` — simulates a charge succeeding while its response times out
- `unavailable`
- `slow` — also accepts `MOCK_PROVIDER_DELAY_SECONDS` and `PROVIDER_TIMEOUT_SECONDS`

The worker retries transient errors with exponential backoff, opens a circuit breaker
after repeated provider failures, and periodically reconciles exhausted pending payments
against the mock provider. The provider stores its idempotent results in the same local
database so a restart or ambiguous timeout cannot create a second simulated charge.

## Tests

```bash
uv run python -m unittest discover -s tests -v
```
