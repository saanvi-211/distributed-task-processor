"""
PostgreSQL repository with optimized query patterns and schema design.
"""
import json
import logging
from datetime import datetime
from typing import Optional, List, Dict, Any
import psycopg2
import psycopg2.extras
from contextlib import contextmanager

logger = logging.getLogger(__name__)

CREATE_SCHEMA = """
CREATE TABLE IF NOT EXISTS task_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id VARCHAR(100) NOT NULL,
    task_name VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'queued',
    payload JSONB,
    result JSONB,
    error TEXT,
    priority INT DEFAULT 5,
    retries INT DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    worker_id VARCHAR(100),
    duration_ms INT GENERATED ALWAYS AS (
        EXTRACT(MILLISECONDS FROM (completed_at - started_at))::INT
    ) STORED
);

-- Optimized indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_task_runs_status ON task_runs(status);
CREATE INDEX IF NOT EXISTS idx_task_runs_task_name ON task_runs(task_name);
CREATE INDEX IF NOT EXISTS idx_task_runs_created_at ON task_runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_task_runs_status_created ON task_runs(status, created_at DESC);

-- Partitioned view for recent tasks (reduces scan range)
CREATE OR REPLACE VIEW recent_task_runs AS
    SELECT * FROM task_runs WHERE created_at > NOW() - INTERVAL '7 days';
"""

class TaskRepository:
    def __init__(self, dsn: str):
        self.dsn = dsn

    @contextmanager
    def _conn(self):
        conn = psycopg2.connect(self.dsn, cursor_factory=psycopg2.extras.RealDictCursor)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def migrate(self):
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_SCHEMA)
        logger.info("Database migration complete")

    def insert_task(self, task_id: str, name: str, payload: dict, priority: int = 5) -> str:
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO task_runs (task_id, task_name, payload, priority, status)
                       VALUES (%s, %s, %s, %s, 'queued') RETURNING id""",
                    (task_id, name, json.dumps(payload), priority)
                )
                return str(cur.fetchone()["id"])

    def mark_started(self, task_id: str, worker_id: str):
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE task_runs SET status='running', started_at=NOW(), worker_id=%s WHERE task_id=%s",
                    (worker_id, task_id)
                )

    def mark_completed(self, task_id: str, result: Any):
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE task_runs SET status='completed', completed_at=NOW(), result=%s WHERE task_id=%s",
                    (json.dumps(result), task_id)
                )

    def mark_failed(self, task_id: str, error: str, retries: int):
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE task_runs SET status=%s, error=%s, retries=%s, completed_at=NOW() WHERE task_id=%s",
                    ("failed" if retries >= 3 else "retrying", error, retries, task_id)
                )

    def get_stats(self) -> Dict[str, Any]:
        """Optimized single-query stats using conditional aggregation."""
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*) FILTER (WHERE status='completed') AS completed,
                        COUNT(*) FILTER (WHERE status='failed') AS failed,
                        COUNT(*) FILTER (WHERE status='running') AS running,
                        COUNT(*) FILTER (WHERE status='queued') AS queued,
                        AVG(duration_ms) FILTER (WHERE status='completed') AS avg_duration_ms,
                        COUNT(*) AS total
                    FROM recent_task_runs
                """)
                return dict(cur.fetchone())

    def get_recent(self, limit: int = 20) -> List[Dict]:
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT * FROM recent_task_runs ORDER BY created_at DESC LIMIT %s",
                    (limit,)
                )
                return [dict(r) for r in cur.fetchall()]
