"""
Redis-backed async task queue using sorted sets (priority queue)
and pub/sub for real-time result delivery.
"""
import json
import time
import uuid
import redis
from typing import Any, Optional, Dict
from dataclasses import dataclass, asdict

@dataclass
class Task:
    id: str
    name: str
    payload: Dict[str, Any]
    priority: int = 5  # 1=highest, 10=lowest
    created_at: float = None
    status: str = "queued"
    retries: int = 0
    max_retries: int = 3

    def __post_init__(self):
        if not self.id:
            self.id = str(uuid.uuid4())
        if not self.created_at:
            self.created_at = time.time()

class TaskQueue:
    """
    Redis sorted-set queue: score = priority + timestamp for stable ordering.
    Pub/sub channel notifies workers of new tasks (avoids polling).
    """

    QUEUE_KEY = "tasks:queue"
    PROCESSING_KEY = "tasks:processing"
    RESULT_CHANNEL = "tasks:results"
    DEAD_LETTER_KEY = "tasks:dead_letter"

    def __init__(self, redis_url: str = "redis://localhost:6379"):
        self.r = redis.from_url(redis_url, decode_responses=True)
        self.pubsub = self.r.pubsub()

    def enqueue(self, name: str, payload: Dict[str, Any], priority: int = 5) -> Task:
        task = Task(id=str(uuid.uuid4()), name=name, payload=payload, priority=priority)
        score = priority * 1_000_000 + task.created_at  # priority-weighted score
        serialized = json.dumps(asdict(task))
        self.r.zadd(self.QUEUE_KEY, {serialized: score})
        self.r.publish(self.RESULT_CHANNEL, json.dumps({"event": "task_queued", "task_id": task.id}))
        return task

    def dequeue(self, timeout: int = 1) -> Optional[Task]:
        """
        Atomic pop from sorted set — ZPOPMIN gives lowest score (highest priority).
        Move to processing set with expiry for fault tolerance.
        """
        items = self.r.zpopmin(self.QUEUE_KEY, 1)
        if not items:
            return None
        serialized, _ = items[0]
        task_data = json.loads(serialized)
        task = Task(**task_data)
        # Track in-flight tasks
        self.r.hset(self.PROCESSING_KEY, task.id, serialized)
        self.r.expire(self.PROCESSING_KEY, 300)  # 5 min timeout
        return task

    def complete(self, task: Task, result: Any = None):
        self.r.hdel(self.PROCESSING_KEY, task.id)
        event = {"event": "task_completed", "task_id": task.id, "result": result}
        self.r.publish(self.RESULT_CHANNEL, json.dumps(event))

    def fail(self, task: Task, error: str):
        self.r.hdel(self.PROCESSING_KEY, task.id)
        if task.retries < task.max_retries:
            task.retries += 1
            task.status = "retrying"
            score = task.priority * 1_000_000 + time.time() + (60 * task.retries)
            self.r.zadd(self.QUEUE_KEY, {json.dumps(asdict(task)): score})
        else:
            task.status = "failed"
            self.r.lpush(self.DEAD_LETTER_KEY, json.dumps(asdict(task)))
        event = {"event": "task_failed", "task_id": task.id, "error": error, "retries": task.retries}
        self.r.publish(self.RESULT_CHANNEL, json.dumps(event))

    def queue_length(self) -> int:
        return self.r.zcard(self.QUEUE_KEY)

    def processing_count(self) -> int:
        return self.r.hlen(self.PROCESSING_KEY)

    def dead_letter_count(self) -> int:
        return self.r.llen(self.DEAD_LETTER_KEY)
