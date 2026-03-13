# JobFlow — Distributed Job Scheduler

A production-grade distributed task queue built with **FastAPI**, **Redis**, and **Docker**.  
Modelled after the same architecture used by Amazon SQS, Uber Cadence, and Celery.

![Python](https://img.shields.io/badge/Python-3.11-blue?style=flat-square&logo=python)
![FastAPI](https://img.shields.io/badge/FastAPI-0.111-009688?style=flat-square&logo=fastapi)
![Redis](https://img.shields.io/badge/Redis-7-red?style=flat-square&logo=redis)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

---

## What It Does

JobFlow lets any service offload slow or failure-prone work to background workers:

- A user checks out → **payment job** is queued, checkout returns instantly
- An order is placed → **email job** fires without blocking the response
- End of month → **report generation** runs asynchronously in the background

Workers pull jobs from a **priority queue** (CRITICAL before HIGH before NORMAL before LOW), execute them, and **automatically retry** on failure — all observable through a live monitoring dashboard.

---

## Architecture

```
Client
  │
  │  POST /jobs
  ▼
┌─────────────┐       ┌──────────────────────────────┐
│  FastAPI    │──────▶│  Redis Sorted Set (ZSET)      │
│  REST API   │       │  score = -(priority×10¹²)     │
│  :8000      │       │         + created_at          │
└─────────────┘       └──────────┬───────────────────┘
                                 │  BZPOPMIN (blocking pop)
                    ┌────────────┼────────────┐
                    ▼            ▼            ▼
               worker-1     worker-2     worker-3
               executes     executes     executes
               retries      retries      retries
                    │            │            │
                    └────────────┴────────────┘
                                 │
                                 ▼
                    ┌────────────────────────┐
                    │  dashboard.html        │
                    │  polls GET /jobs       │
                    │  every 2.5 seconds     │
                    └────────────────────────┘
```

---

## Features

| Feature | Details |
|---|---|
| **Priority Queue** | 4 levels: CRITICAL › HIGH › NORMAL › LOW via Redis ZSET |
| **Auto-Retry** | Per-job `max_retries` with configurable backoff delay |
| **Horizontal Scaling** | `docker compose up --scale worker=N` — no code changes |
| **REST API** | `POST /jobs` returns HTTP 202 immediately; poll `GET /jobs/{id}` |
| **Live Dashboard** | Flower-style UI — workers, throughput chart, job logs drawer |
| **Worker IDs** | Auto-resolved from Docker hostname — `worker-1`, `worker-2`, … |
| **Graceful Shutdown** | Workers catch SIGTERM, finish current job, then stop cleanly |
| **Job Persistence** | Redis stores all job state (payload, status, logs, result) for 24h |
| **Health Checks** | `GET /health` — API + Redis status; Docker healthcheck on Redis |
| **Swagger UI** | Auto-generated API docs at `http://localhost:8000/docs` |

---

## Project Structure

```
jobflow/
│
├── app/
│   ├── models.py          # Job dataclass — JSON-serializable, Redis-ready
│   ├── redis_queue.py     # RedisJobQueue — ZSET priority + BZPOPMIN dequeue
│   ├── tasks.py           # Task handlers + TASK_REGISTRY (add new tasks here)
│   └── api.py             # FastAPI app — all REST endpoints
│
├── workers/
│   └── worker_v2.py       # Worker process — smart ID, SIGTERM-aware, retry logic
│
├── dashboard.html          # Standalone monitoring UI (open in browser)
│
├── Dockerfile.api          # API container (python:3.11-slim + uvicorn)
├── Dockerfile.worker       # Worker container (python:3.11-slim)
├── docker-compose.yml      # Full stack: redis + api + 1 worker (scalable)
│
├── requirements.txt        # All Python dependencies (combined)
├── requirements.api.txt    # API-only dependencies
└── requirements.worker.txt # Worker-only dependencies
```

---

## Quick Start

### Option A — Docker (recommended)

**Prerequisites:** [Docker Desktop](https://www.docker.com/products/docker-desktop/)

```bash
# 1. Clone
git clone https://github.com/your-username/jobflow.git
cd jobflow

# 2. Start the full stack
docker compose up --build

# 3. Open the dashboard
open dashboard.html          # macOS
start dashboard.html         # Windows
xdg-open dashboard.html      # Linux

# 4. Browse the API docs
open http://localhost:8000/docs
```

**Scale workers up or down at any time — no restart required:**
```bash
docker compose up --scale worker=5
```

---

### Option B — Local (no Docker)

**Prerequisites:** Python 3.10+, Redis running locally

```bash
# Start Redis (or use Docker just for Redis)
docker run -p 6379:6379 redis:7-alpine

# Install dependencies
pip install -r requirements.txt

# Terminal 1 — API
REDIS_HOST=localhost uvicorn app.api:app --reload --port 8000

# Terminal 2 — Worker 1
REDIS_HOST=localhost WORKER_ID=worker-1 python workers/worker_v2.py

# Terminal 3 — Worker 2
REDIS_HOST=localhost WORKER_ID=worker-2 python workers/worker_v2.py

# Open the dashboard
open dashboard.html
```

---

## API Reference

### Submit a Job

```http
POST /jobs
Content-Type: application/json

{
  "task_type":   "process_payment",
  "payload":     { "amount": 99.99, "card": "****4242" },
  "priority":    4,
  "max_retries": 3
}
```

**Response — HTTP 202 Accepted:**
```json
{
  "job_id":      "a3f8c012-4b2e-...",
  "status":      "PENDING",
  "priority":    4,
  "queue_depth": 2
}
```

### Poll Job Status

```http
GET /jobs/{job_id}
```

```json
{
  "job_id":      "a3f8c012-4b2e-...",
  "status":      "COMPLETED",
  "worker_id":   "worker-2",
  "retries":     1,
  "result":      { "transaction_id": "TXN-482910", "status": "approved" },
  "logs": [
    "[14:01:40] Enqueued (priority=CRITICAL)",
    "[14:01:40] Picked up by worker-2",
    "[14:01:41] ERROR: Payment gateway timed out",
    "[14:01:43] Retry 1/3 in 2.0s",
    "[14:01:45] Payment approved: TXN-482910",
    "[14:01:45] Completed in 1.67s"
  ]
}
```

### All Endpoints

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Submit a job (HTTP 202) |
| `GET` | `/jobs/{id}` | Get status, result, and logs |
| `GET` | `/jobs?limit=N` | List recent jobs |
| `DELETE` | `/jobs/{id}` | Cancel a PENDING job |
| `GET` | `/health` | API + Redis health check |
| `GET` | `/stats` | Aggregated queue statistics |
| `GET` | `/workers` | Live worker heartbeat registry |

---

## Task Types

| Task Type | Description | Simulated Failure Rate |
|---|---|---|
| `send_email` | SMTP delivery | 12% |
| `process_payment` | Payment gateway authorization | 18% timeout + 5% declined |
| `generate_report` | Database query + PDF render | 8% |
| `send_notification` | Push notification dispatch | 5% |

### Adding a New Task Type

Edit `app/tasks.py` — no other files need to change:

```python
def resize_image(job: Job) -> dict:
    job.log(f"Resizing {job.payload['filename']}...")
    # ... your logic here ...
    return {"output": "resized_800x600.jpg"}

TASK_REGISTRY["resize_image"] = resize_image
```

Then submit it:
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_type":"resize_image","payload":{"filename":"photo.jpg"},"priority":2}'
```

---

## Priority Levels

| Value | Name | Use Case |
|---|---|---|
| `4` | `CRITICAL` | Payments, security alerts — runs first |
| `3` | `HIGH` | Transactional emails, order confirmations |
| `2` | `NORMAL` | Report generation, data sync (default) |
| `1` | `LOW` | Newsletters, analytics batch jobs |

FIFO ordering is preserved within the same priority level.

---

## Environment Variables

### Worker

| Variable | Default | Description |
|---|---|---|
| `WORKER_ID` | *(auto)* | Override worker name (e.g. `worker-1`) |
| `WORKER_INDEX` | *(auto)* | Set numeric index — becomes `worker-{n}` |
| `REDIS_HOST` | `redis` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |
| `RETRY_DELAY` | `2.0` | Seconds to wait before a retry |
| `LOG_LEVEL` | `INFO` | Python logging level |

**Worker ID is resolved automatically** from the Docker Compose replica hostname:
```
jobflow-worker-1  →  worker-1
jobflow-worker-3  →  worker-3
```

### API

| Variable | Default | Description |
|---|---|---|
| `REDIS_HOST` | `redis` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |

---

## Monitoring Dashboard

Open `dashboard.html` directly in any browser — no build step, no server required.

**Panels:**
- **Stat cards** — queue depth, completed, failed, retried, active workers
- **Throughput chart** — completed vs failed jobs over the last 30 poll cycles
- **Status ring** — live distribution of PENDING / RUNNING / COMPLETED / FAILED
- **Worker pool** — each worker card shows IDLE / BUSY, current task type, last heartbeat
- **Job table** — filterable by status; click any row to open full logs + result drawer
- **Submit form** — enqueue jobs directly from the browser

When the API is unreachable, the dashboard automatically falls back to realistic mock data — useful for demos without a running backend.

---

## Concepts Demonstrated

| Concept | Implementation |
|---|---|
| **Priority Queue** | Redis Sorted Set with `score = -(priority×10¹²) + timestamp` |
| **Distributed Workers** | Stateless Docker containers sharing one Redis queue |
| **Producer-Consumer Pattern** | API produces, workers consume via `BZPOPMIN` |
| **Blocking I/O** | `BZPOPMIN` sleeps the worker thread until a job arrives |
| **Fault Tolerance** | Per-job retry counter, re-enqueue on failure, permanent FAILED state |
| **Graceful Shutdown** | `SIGTERM` handler lets workers drain before stopping |
| **Observability** | Worker heartbeats, per-job logs, stats counters, live dashboard |
| **REST Semantics** | HTTP 202 for async submission, 404 for unknown jobs, 409 for invalid state |

---

## Tech Stack

- **Python 3.11** — worker and API runtime
- **FastAPI** — async REST framework with auto-generated Swagger docs
- **Redis 7** — priority queue (Sorted Set) + job store (String/JSON)
- **Docker Compose** — multi-container orchestration
- **Vanilla JS + CSS** — zero-dependency monitoring dashboard

---

## License

MIT — free to use, fork, and build on.
