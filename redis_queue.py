"""
redis_queue.py — Redis-backed Priority Queue

Uses Redis Sorted Set (ZSET) where:
  score = -(priority * 1e12) + created_at

  Lower score = dequeued first, so:
    CRITICAL (4) -> most negative score -> first out
    FIFO within same priority (older created_at = slightly smaller score)

Job payloads stored at:  jobflow:job:{job_id}   (string, JSON, 24h TTL)
Queue:                   jobflow:queue           (sorted set of job_ids)
Stats:                   jobflow:stats           (hash of counters)
Workers:                 jobflow:workers         (hash: worker_id -> JSON)
"""
import time
import redis
import json
from typing import Optional
from models import Job, Priority

QUEUE_KEY   = "jobflow:queue"
JOB_PREFIX  = "jobflow:job:"
STATS_KEY   = "jobflow:stats"
WORKERS_KEY = "jobflow:workers"


def _score(priority: int, created_at: float) -> float:
    return -(priority * 1e12) + created_at


class RedisJobQueue:
    def __init__(self, host: str = "redis", port: int = 6379, db: int = 0):
        self.r = redis.Redis(host=host, port=port, db=db, decode_responses=True)

    # Write
    def enqueue(self, job: Job) -> None:
        pipe = self.r.pipeline()
        pipe.set(f"{JOB_PREFIX}{job.job_id}", job.to_json(), ex=86400)
        score = _score(job.priority, job.created_at)
        pipe.zadd(QUEUE_KEY, {job.job_id: score})
        pipe.execute()
        job.log(f"Enqueued (priority={Priority(job.priority).name})")

    def dequeue(self, timeout: float = 2.0) -> Optional[Job]:
        result = self.r.bzpopmin(QUEUE_KEY, timeout=timeout)
        if not result:
            return None
        _, job_id, _ = result
        raw = self.r.get(f"{JOB_PREFIX}{job_id}")
        if not raw:
            return None
        return Job.from_json(raw)

    def save(self, job: Job) -> None:
        self.r.set(f"{JOB_PREFIX}{job.job_id}", job.to_json(), ex=86400)

    def requeue(self, job: Job) -> None:
        self.enqueue(job)

    # Read
    def get_job(self, job_id: str) -> Optional[Job]:
        raw = self.r.get(f"{JOB_PREFIX}{job_id}")
        return Job.from_json(raw) if raw else None

    def queue_length(self) -> int:
        return self.r.zcard(QUEUE_KEY)

    def get_all_jobs(self, limit: int = 100) -> list:
        keys = self.r.keys(f"{JOB_PREFIX}*")[:limit]
        jobs = []
        for k in keys:
            raw = self.r.get(k)
            if raw:
                try:
                    jobs.append(json.loads(raw))
                except Exception:
                    pass
        return sorted(jobs, key=lambda j: j.get("created_at", 0), reverse=True)

    # Stats
    def increment_stat(self, field: str) -> None:
        self.r.hincrby(STATS_KEY, field, 1)

    def get_stats(self) -> dict:
        raw = self.r.hgetall(STATS_KEY)
        return {k: int(v) for k, v in raw.items()}

    # Worker registry
    def heartbeat(self, worker_id: str, status: str, task_type: Optional[str]) -> None:
        """
        Update worker liveness. Called every poll cycle.
        status:    "idle" | "running:<job_id_prefix>" | "stopped"
        task_type: currently running task type, or None
        """
        self.r.hset(WORKERS_KEY, worker_id, json.dumps({
            "status":    status,
            "task_type": task_type,
            "ts":        time.time(),
        }))
        self.r.expire(WORKERS_KEY, 60)

    def get_workers(self) -> dict:
        raw = self.r.hgetall(WORKERS_KEY)
        return {k: json.loads(v) for k, v in raw.items()}

    def ping(self) -> bool:
        try:
            return self.r.ping()
        except Exception:
            return False
