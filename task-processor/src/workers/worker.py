"""
Distributed worker: subscribes to Redis pub/sub for task notifications,
processes tasks concurrently, reports results back.
"""
import os
import time
import uuid
import json
import logging
import threading
from typing import Callable, Dict
from src.queue.task_queue import TaskQueue, Task
from src.db.repository import TaskRepository
from src.monitoring.logger import get_logger

logger = get_logger(__name__)

TASK_HANDLERS: Dict[str, Callable] = {}

def register_task(name: str):
    """Decorator to register a task handler."""
    def decorator(fn: Callable):
        TASK_HANDLERS[name] = fn
        return fn
    return decorator

# ---- Sample task handlers ----

@register_task("process_data")
def process_data(payload: dict) -> dict:
    """Simulate data processing pipeline."""
    time.sleep(0.05)
    return {"processed": True, "rows": payload.get("rows", 0) * 2}

@register_task("send_notification")
def send_notification(payload: dict) -> dict:
    """Simulate notification dispatch."""
    time.sleep(0.01)
    return {"sent": True, "recipient": payload.get("email")}

@register_task("generate_report")
def generate_report(payload: dict) -> dict:
    """Simulate report generation."""
    time.sleep(0.1)
    return {"report_url": f"/reports/{uuid.uuid4()}.pdf", "pages": 12}

# ---- Worker class ----

class Worker:
    def __init__(
        self,
        worker_id: str = None,
        redis_url: str = None,
        db_url: str = None,
        concurrency: int = 4,
    ):
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.queue = TaskQueue(redis_url or os.getenv("REDIS_URL", "redis://localhost:6379"))
        self.repo = TaskRepository(db_url or os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/taskdb"))
        self.concurrency = concurrency
        self.running = False
        self._semaphore = threading.Semaphore(concurrency)

    def _process_task(self, task: Task):
        with self._semaphore:
            logger.info("task_started", task_id=task.id, name=task.name, worker=self.worker_id)
            self.repo.mark_started(task.id, self.worker_id)
            try:
                handler = TASK_HANDLERS.get(task.name)
                if not handler:
                    raise ValueError(f"No handler registered for task: {task.name}")
                result = handler(task.payload)
                self.queue.complete(task, result)
                self.repo.mark_completed(task.id, result)
                logger.info("task_completed", task_id=task.id, name=task.name)
            except Exception as e:
                error_msg = str(e)
                self.queue.fail(task, error_msg)
                self.repo.mark_failed(task.id, error_msg, task.retries)
                logger.error("task_failed", task_id=task.id, error=error_msg)

    def run(self):
        logger.info("worker_started", worker_id=self.worker_id, concurrency=self.concurrency)
        self.running = True
        while self.running:
            task = self.queue.dequeue()
            if task:
                t = threading.Thread(target=self._process_task, args=(task,), daemon=True)
                t.start()
            else:
                time.sleep(0.05)  # Back off when queue is empty

    def stop(self):
        self.running = False
        logger.info("worker_stopped", worker_id=self.worker_id)
