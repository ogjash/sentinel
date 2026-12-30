# Sentinel Payments

A local-only payment-processing demo. It uses a fake provider and PostgreSQL; it does not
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

Set `DATABASE_URL` to your PostgreSQL connection string when running outside Compose.
The default is `postgresql://sentinel:sentinel_dev_password@localhost:5433/sentinel`.
Compose publishes PostgreSQL on host port `5433` to avoid colliding with a local
PostgreSQL server already using the default port.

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

## Run with Docker Compose

Build the image and start the API and worker:

```bash
docker compose up --build
```

The API is available at `http://localhost:8000`; the worker processes accepted
payments in the background. Compose starts PostgreSQL and waits for it to be healthy before starting the API and
worker. PostgreSQL data is stored in the `postgres-data` named volume. It survives
container restarts and `docker compose down`; remove it only when you intentionally
want to erase the local database:

```bash
docker compose down --volumes
```

The previous SQLite database is not imported automatically. Its old Compose volume is
left untouched; the PostgreSQL database starts empty.

The local Compose database credentials are for development only. Set
`POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB` in an ignored `.env` file to
override them. If `POSTGRES_PASSWORD` contains URL-reserved characters, also set
`DATABASE_URL` in that file and URL-encode the password in the connection string.
Inside Compose, use `postgres` as the database hostname; from your host machine, use
`localhost:5433`.

Submit a payment with the same `curl` command above. Check the service status with:

```bash
docker compose ps
docker compose logs -f worker
```

To try a provider fault mode, set it when starting Compose, for example:

```bash
MOCK_PROVIDER_MODE=timeout-after-charge docker compose up --build
```

This mode is configured for the whole worker, so stop the stack and restart it with
`MOCK_PROVIDER_MODE=success` to return to normal processing.

## Run a sustained load drill

With Docker available, run a continuous stream of synthetic payments for three minutes
at five requests per second:

```bash
make load
```

The k6 runner is an optional Compose profile, so it only starts for this command. It
uses the Compose network to send requests to the API and creates a unique
`Idempotency-Key` per request. Tune the drill as needed:

```bash
make load DURATION=5m RATE=10
```

`RATE` is the target payment requests per second. Increase `PRE_ALLOCATED_VUS` or
`MAX_VUS` if k6 reports dropped iterations. The worker processes payments in the
background; a high request rate can cause the pending queue to grow, so start with the
defaults and compare the queue backlog and payment outcomes between drills.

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
docker compose up -d postgres
uv run python -m unittest discover -s tests -v
```

The test suite connects to the configured PostgreSQL database and creates unique test
payments; it does not delete database contents.
