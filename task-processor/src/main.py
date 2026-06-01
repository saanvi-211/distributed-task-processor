"""
Main entry point: HTTP API for submitting tasks + monitoring dashboard.
"""
import os
import threading
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Dict, Any, Optional
from src.queue.task_queue import TaskQueue
from src.db.repository import TaskRepository
from src.workers.worker import Worker
from src.monitoring.logger import get_logger

logger = get_logger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
DB_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/taskdb")

queue = TaskQueue(REDIS_URL)
repo = TaskRepository(DB_URL)

app = FastAPI(title="Distributed Task Processor", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class TaskRequest(BaseModel):
    name: str
    payload: Dict[str, Any] = {}
    priority: Optional[int] = 5

@app.on_event("startup")
async def startup():
    repo.migrate()
    worker = Worker(redis_url=REDIS_URL, db_url=DB_URL, concurrency=4)
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    logger.info("server_started", workers=4)

@app.post("/tasks", status_code=202)
def submit_task(req: TaskRequest):
    task = queue.enqueue(req.name, req.payload, req.priority)
    repo.insert_task(task.id, task.name, task.payload, task.priority)
    return {"task_id": task.id, "status": "queued"}

@app.get("/tasks/stats")
def get_stats():
    return {
        "queue": {
            "pending": queue.queue_length(),
            "processing": queue.processing_count(),
            "dead_letter": queue.dead_letter_count(),
        },
        "database": repo.get_stats(),
    }

@app.get("/tasks/recent")
def get_recent(limit: int = 20):
    return repo.get_recent(limit)

@app.get("/health")
def health():
    return {"status": "ok", "redis": "connected", "postgres": "connected"}
