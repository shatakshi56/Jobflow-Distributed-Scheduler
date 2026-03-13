"""
worker.py — Worker process
Pulls jobs from Redis, executes handlers, handles retries.
Designed to run as an independent Docker container.

Worker ID resolution (in priority order):
  1. WORKER_ID env var              → use as-is           (e.g. "worker-1")
  2. WORKER_INDEX env var           → "worker-{index}"    (e.g. WORKER_INDEX=3 → "worker-3")
  3. Docker Compose replica index   → parsed from hostname (e.g. "jobflow-worker-3" → "worker-3")
  4. Fallback                       → "worker-{short_hostname}"

This means `docker compose up --scale worker=5` automatically produces:
  worker-1, worker-2, worker-3, worker-4, worker-5
with zero extra configuration.
"""
import os
import sys
import re
import time
import signal
import socket
import logging

sys.path.insert(0, os.path.dirname(__file__))

from models import Job, JobStatus, Priority
from redis_queue import RedisJobQueue
from tasks import get_handler


# ── Worker ID resolution ───────────────────────────────────────────────────────

def resolve_worker_id() -> str:
    """
    Determine a clean, human-readable worker ID.

    Docker Compose sets the container hostname to something like:
      jobflow-worker-3   (service "worker", replica 3)
      94f2a1b8c3d0       (older Compose — raw container ID hex)

    We parse the trailing replica number from the hostname so that workers
    automatically get IDs worker-1, worker-2, worker-3 ... without any
    manual environment variable configuration.
    """
    # 1. Explicit WORKER_ID override — highest priority
    explicit = os.environ.get("WORKER_ID", "").strip()
    if explicit:
        return explicit

    # 2. WORKER_INDEX — useful for Kubernetes StatefulSet pod ordinals
    #    (e.g. WORKER_INDEX=3  →  "worker-3")
    index = os.environ.get("WORKER_INDEX", "").strip()
    if index.isdigit():
        return f"worker-{index}"

    # 3. Parse Docker Compose replica index from container hostname
    #    Compose hostnames follow the pattern: <project>-<service>-<replica>
    #    Examples:  jobflow-worker-1  |  myapp-worker-3  |  worker-2
    hostname = socket.gethostname()
    match = re.search(r"-(\d+)$", hostname)
    if match:
        replica = int(match.group(1))
        return f"worker-{replica}"

    # 4. Fallback: shorten hostname to 8 chars so logs stay readable
    short = hostname[:8]
    return f"worker-{short}"


WORKER_ID   = resolve_worker_id()
REDIS_HOST  = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT  = int(os.environ.get("REDIS_PORT", 6379))
RETRY_DELAY = float(os.environ.get("RETRY_DELAY", "2.0"))
LOG_LEVEL   = os.environ.get("LOG_LEVEL", "INFO")


# ── Logging — aligned columns make distributed logs easy to scan ───────────────
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format=f"%(asctime)s  [{WORKER_ID:>10}]  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ── Graceful shutdown ──────────────────────────────────────────────────────────
_running = True

def _handle_signal(sig, frame):
    global _running
    log.info(f"Signal {sig} received — finishing current job then stopping...")
    _running = False

signal.signal(signal.SIGTERM, _handle_signal)   # Docker/K8s sends this on stop
signal.signal(signal.SIGINT,  _handle_signal)   # Ctrl+C


# ── Core execution ─────────────────────────────────────────────────────────────
def execute(job: Job, queue: RedisJobQueue) -> None:
    job.status     = JobStatus.RUNNING
    job.started_at = time.time()
    job.worker_id  = WORKER_ID
    job.log(f"Picked up by {WORKER_ID}")
    queue.save(job)
    queue.heartbeat(WORKER_ID, f"running:{job.job_id[:8]}", job.task_type)

    try:
        handler    = get_handler(job.task_type)
        job.result = handler(job)
        job.status      = JobStatus.COMPLETED
        job.finished_at = time.time()
        elapsed = job.finished_at - job.started_at
        job.log(f"Completed in {elapsed:.2f}s")
        queue.save(job)
        queue.increment_stat("completed")
        log.info(f"OK   {job.job_id[:8]}  ({job.task_type})  in {elapsed:.2f}s")

    except Exception as exc:
        job.error = str(exc)
        job.log(f"ERROR: {exc}")
        log.warning(f"ERR  {job.job_id[:8]}  failed: {exc}")

        if job.retries < job.max_retries:
            job.retries += 1
            job.status   = JobStatus.RETRYING
            job.log(f"Retry {job.retries}/{job.max_retries} in {RETRY_DELAY}s")
            queue.save(job)
            queue.increment_stat("retried")
            log.info(f"RTY  {job.job_id[:8]}  retry {job.retries}/{job.max_retries}")
            time.sleep(RETRY_DELAY)
            job.status     = JobStatus.PENDING
            job.started_at = None
            queue.requeue(job)
        else:
            job.status      = JobStatus.FAILED
            job.finished_at = time.time()
            job.log(f"Permanently failed after {job.max_retries} retries")
            queue.save(job)
            queue.increment_stat("failed")
            log.error(f"FAIL {job.job_id[:8]}  permanently failed")


# ── Main loop ──────────────────────────────────────────────────────────────────
def main():
    log.info(f"Starting  {WORKER_ID}  |  Redis={REDIS_HOST}:{REDIS_PORT}")
    queue = RedisJobQueue(host=REDIS_HOST, port=REDIS_PORT)

    for attempt in range(30):
        if queue.ping():
            log.info("Redis connection established")
            break
        log.warning(f"Redis not ready — attempt {attempt+1}/30, retrying in 2s...")
        time.sleep(2)
    else:
        log.error("Could not connect to Redis after 30 attempts. Exiting.")
        sys.exit(1)

    queue.increment_stat("workers_started")
    queue.heartbeat(WORKER_ID, "idle", None)
    log.info(f"{WORKER_ID} ready — waiting for jobs...")

    jobs_processed = 0
    while _running:
        queue.heartbeat(WORKER_ID, "idle", None)
        job = queue.dequeue(timeout=2.0)
        if job is None:
            continue
        queue.increment_stat("total")
        jobs_processed += 1
        execute(job, queue)

    queue.heartbeat(WORKER_ID, "stopped", None)
    log.info(f"{WORKER_ID} stopped — processed {jobs_processed} jobs this session")


if __name__ == "__main__":
    main()
