# Real-time event processing platform

Full-stack demo: **FastAPI** ingests events → **Kafka** → **async consumers** → optional **Redis** metrics / in-memory views → **React** dashboard (Vite + Tailwind).

## What you get

- REST API with Prometheus-style `/metrics`, health, DLQ list/retry, recent processed events
- Kafka producer (async, retries) and consumers (task processor, analytics, notifications)
- Dead-letter topic + in-gateway DLQ view fed from Kafka
- Dashboard: send events, live stream, metrics charts, health, DLQ

## Prerequisites

- **Docker** (optional but easiest): Docker Compose **v2.20+** recommended (`service_completed_successfully` for topic init)
- **Without Docker**: Python 3.12+, Node 20+, a running Kafka cluster

## Quick start (all services in Docker)

From the **repository root** (where `docker-compose.yml` lives):

```bash
docker compose up --build
```

Then open:

| Service   | URL                          |
|----------|------------------------------|
| Dashboard | http://localhost:8080        |
| API      | http://localhost:8000        |
| Kafka (host clients) | `localhost:9092` |

Compose uses **`apache/kafka:4.0.2`** in **KRaft** mode (no Zookeeper). A one-shot **`kafka-init`** job creates the six topics.

Optional:

```bash
REDIS_URL=redis://host.docker.internal:6379 docker compose up --build
```

Stop:

```bash
docker compose down
```

## Manual run (no app containers)

If you run Kafka yourself (any install), use **`RUN.txt`** in this repo for copy-paste steps: venv, `uvicorn`, three consumer processes, `npm run dev`, and a correct `curl` example for `POST /events`.

Backend package name is **`api_gateway`** (underscore). Run API from `backend` with:

```bash
cd backend && PYTHONPATH=. .venv/bin/uvicorn api_gateway.main:app --host 0.0.0.0 --port 8000
```

## Environment variables

| Variable | Used by | Notes |
|----------|---------|--------|
| `KAFKA_BOOTSTRAP_SERVERS` | API, consumers | e.g. `localhost:9092` on host; `kafka:29092` inside Compose |
| `REDIS_URL` | Optional | Shared metrics / counters across processes |
| `SIMULATE_TASK_FAILURE_RATE` | Task consumer | e.g. `0.05` for DLQ demos |

Copy `backend/sample.env` to `backend/.env` for local runs (pydantic-settings).

## Kafka topics (must exist)

Create once (names are fixed in code):

- `events.tasks`
- `events.general`
- `events.analytics`
- `events.notifications`
- `events.dlq`
- `events.processed`

## API (high level)

| Method | Path | Purpose |
|--------|------|---------|
| `POST` | `/events` | Ingest event (`event_type`, `user_id`, `payload`) |
| `GET` | `/events/recent` | Recent processed events (from `events.processed` tail) |
| `GET` | `/events/dlq` | DLQ mirror (from `events.dlq` tail) |
| `POST` | `/events/dlq/retry` | Re-publish by index from DLQ list |
| `GET` | `/health` | API / producer status |
| `GET` | `/metrics` | Prometheus text |

Example ingest:

```bash
curl -s -X POST http://127.0.0.1:8000/events \
  -H "Content-Type: application/json" \
  -d '{"event_type":"TASK_CREATED","user_id":"user_1","payload":{"task_id":"123","priority":"high"}}'
```

## Project layout

```text
backend/
  api_gateway/          # FastAPI app (main.py, routes, services)
  consumers/            # task_processor, analytics, notification
  shared/               # schemas, kafka helpers, stores, metrics
  Dockerfile
frontend/
  src/                  # Dashboard, components, API client
  Dockerfile
docker-compose.yml
RUN.txt                 # Step-by-step runbook (detailed)
```
