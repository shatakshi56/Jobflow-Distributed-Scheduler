"""
models.py — Job data model (fully JSON-serializable for Redis)
"""
import uuid
import time
from enum import Enum
from dataclasses import dataclass, field, asdict
from typing import Any, List, Optional
import json


class JobStatus(str, Enum):
    PENDING   = "PENDING"
    RUNNING   = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED    = "FAILED"
    RETRYING  = "RETRYING"


class Priority(int, Enum):
    LOW      = 1
    NORMAL   = 2
    HIGH     = 3
    CRITICAL = 4


@dataclass
class Job:
    task_type:   str
    payload:     dict
    priority:    int        = Priority.NORMAL
    max_retries: int        = 3
    job_id:      str        = field(default_factory=lambda: str(uuid.uuid4()))
    status:      str        = JobStatus.PENDING
    retries:     int        = 0
    created_at:  float      = field(default_factory=time.time)
    started_at:  Optional[float] = None
    finished_at: Optional[float] = None
    worker_id:   Optional[str]   = None
    result:      Optional[dict]  = None
    error:       str        = ""
    logs:        List[str]  = field(default_factory=list)

    def log(self, msg: str):
        entry = f"[{time.strftime('%H:%M:%S')}] {msg}"
        self.logs.append(entry)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, data: str) -> "Job":
        d = json.loads(data)
        return cls(**d)

    def to_dict(self) -> dict:
        return asdict(self)
