"""
api.py — FastAPI REST API for the Job Scheduler

Endpoints:
  POST   /jobs              Submit a new job
  GET    /jobs/{job_id}     Get job status and logs
  GET    /jobs              List recent jobs (dashboard feed)
  GET    /health            Health check + Redis ping
  GET    /stats             Queue statistics
  GET    /workers           Live worker status
  DELETE /jobs/{job_id}     (placeholder for job cancellation)

Run with:
  uvicorn api:app --host 0.0.0.0 --port 8000 --reload
"""
import os
import time
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from typing import Any, Optional

# Import app modules (adjust path for Docker)
app_path = os.environ.get("APP_PATH", os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, app_path)

from app.models import Job, Priority
from app.redis_queue import RedisJobQueue

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))

queue = RedisJobQueue(host=REDIS_HOST, port=REDIS_PORT)

app = FastAPI(
    title="JobFlow Scheduler API",
    description="Distributed Job Scheduler — REST API",
    version="2.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Request / Response schemas ─────────────────────────────────────────────────

class SubmitJobRequest(BaseModel):
    task_type:   str  = Field(...,  example="send_email")
    payload:     dict = Field(...,  example={"to": "user@example.com", "subject": "Hello"})
    priority:    int  = Field(2,    ge=1, le=4, description="1=LOW 2=NORMAL 3=HIGH 4=CRITICAL")
    max_retries: int  = Field(3,    ge=0, le=10)


class JobResponse(BaseModel):
    job_id:      str
    task_type:   str
    status:      str
    priority:    int
    retries:     int
    max_retries: int
    created_at:  float
    started_at:  Optional[float]
    finished_at: Optional[float]
    worker_id:   Optional[str]
    result:      Optional[dict]
    error:       str
    logs:        list
    queue_depth: Optional[int] = None


# ── Routes ─────────────────────────────────────────────────────────────────────

@app.post("/jobs", response_model=JobResponse, status_code=202, tags=["Jobs"])
def submit_job(req: SubmitJobRequest):
    """
    Submit a new background job to the queue.
    Returns immediately with job_id — poll GET /jobs/{job_id} for status.
    """
    job = Job(
        task_type   = req.task_type,
        payload     = req.payload,
        priority    = req.priority,
        max_retries = req.max_retries,
    )
    queue.enqueue(job)
    queue.increment_stat("submitted")

    resp = job.to_dict()
    resp["queue_depth"] = queue.queue_length()
    return resp


@app.get("/jobs/{job_id}", response_model=JobResponse, tags=["Jobs"])
def get_job(job_id: str):
    """Get the current status, result, and logs for a specific job."""
    job = queue.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
    return job.to_dict()


@app.get("/jobs", tags=["Jobs"])
def list_jobs(limit: int = Query(50, ge=1, le=500)):
    """List recent jobs — used by the monitoring dashboard."""
    jobs = queue.get_all_jobs(limit=limit)
    return {"jobs": jobs, "count": len(jobs), "queue_depth": queue.queue_length()}


@app.delete("/jobs/{job_id}", tags=["Jobs"])
def cancel_job(job_id: str):
    """Cancel a pending job (removes from queue). Running jobs are not interrupted."""
    job = queue.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
    if job.status not in ("PENDING",):
        raise HTTPException(status_code=409, detail=f"Cannot cancel job in status '{job.status}'")
    # Remove from sorted set (it will still exist as a hash but won't be dequeued)
    queue.r.zrem("jobflow:queue", job_id)
    job.status = "CANCELLED"
    job.log("Cancelled via API")
    queue.save(job)
    return {"cancelled": True, "job_id": job_id}


@app.get("/health", tags=["System"])
def health():
    """Health check — confirms API and Redis connectivity."""
    redis_ok = queue.ping()
    return {
        "status":      "healthy" if redis_ok else "degraded",
        "redis":       "up" if redis_ok else "down",
        "queue_depth": queue.queue_length() if redis_ok else None,
        "timestamp":   time.time(),
    }


@app.get("/stats", tags=["System"])
def stats():
    """Aggregated job statistics from Redis."""
    s = queue.get_stats()
    return {
        "submitted":        s.get("submitted", 0),
        "completed":        s.get("completed", 0),
        "failed":           s.get("failed", 0),
        "retried":          s.get("retried", 0),
        "workers_started":  s.get("workers_started", 0),
        "queue_depth":      queue.queue_length(),
    }


@app.get("/workers", tags=["System"])
def workers():
    """Live worker registry with last heartbeat timestamps."""
    raw = queue.get_workers()
    now = time.time()
    result = {}
    for wid, data in raw.items():
        data["alive"] = (now - data.get("ts", 0)) < 15  # dead if no heartbeat in 15s
        result[wid] = data
    return {"workers": result, "count": len(result)}
