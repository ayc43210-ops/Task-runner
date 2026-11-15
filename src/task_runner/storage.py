import json
import os
from pathlib import Path
from typing import Protocol

import psycopg
from psycopg.rows import DictRow, dict_row

from task_runner import jobs
from task_runner.database import DB_PATH, initialize_database
from task_runner.postgres_store import initialize_postgres


def make_store(backend: str, db_path: Path, dsn: str | None = None) -> JobStore:
    if backend == "sqlite":
        return SQLiteJobStore(db_path)
    if backend == "postgres":
        dsn = dsn or os.environ.get("TASKRUNNER_PG_DSN")
        if dsn is None:
            raise SystemExit("postgres backend needs TASKRUNNER_PG_DSN (or --dsn)")
        return PostgresJobStore(dsn)
    raise SystemExit(f"unknown backend: {backend}")


class JobStore(Protocol):
    """Protocol defining the storage backend interface for the task runner."""

    def submit_job(self, job_type: str, payload: dict, idempotency_key: str | None = None) -> int:
        """Submit a new job and return its ID. Handles idempotency."""
        ...

    def get_job(self, job_id: int) -> dict | None:
        """Retrieve a single job record by ID."""
        ...

    def claim_job(self, lease_seconds: float) -> dict | None:
        """Atomically claim the next pending or retryable job."""
        ...

    def mark_completed(self, job_id: int, attempts: int, result: str) -> bool:
        """Mark a job as successfully completed with its result."""
        ...

    def mark_failed(self, job_id: int, attempts: int, error: str) -> bool:
        """Mark a job as permanently failed."""
        ...

    def mark_retry(self, job_id: int, attempts: int, error: str, delay: float) -> bool:
        """Schedule a failed job for retry after a backoff delay."""
        ...

    def renew_lease(self, job_id: int, attempts: int, lease_seconds: float) -> bool:
        """Extend the execution lease for a running job (heartbeat)."""
        ...

    def recover_expired_leases(self, max_attempts: int) -> int:
        """Reset abandoned jobs whose leases expired back to pending or failed."""
        ...

    def expire_idempotency_keys(self, ttl_hours: float) -> int:
        """Clean up old idempotency keys."""
        ...
        
class SQLiteJobStore:
    def __init__(self, db_path: Path = DB_PATH):
        self.db_path = db_path
        initialize_database(self.db_path)

    def submit_job(self, job_type: str, payload: dict, idempotency_key: str | None = None) -> int:
        return jobs.submit_job(job_type, payload, db_path=self.db_path, idempotency_key=idempotency_key)

    def get_job(self, job_id: int) -> dict | None:
        return jobs.get_job(job_id, db_path=self.db_path)

    def claim_job(self, lease_seconds: float) -> dict | None:
        return jobs.claim_job(db_path=self.db_path, lease_seconds=lease_seconds)

    def mark_completed(self, job_id: int, attempts: int, result: str) -> bool:
        return jobs.mark_completed(job_id, attempts, result, db_path=self.db_path)

    def mark_failed(self, job_id: int, attempts: int, error: str) -> bool:
        return jobs.mark_failed(job_id, attempts, error, db_path=self.db_path)

    def mark_retry(self, job_id: int, attempts: int, error: str, delay: float) -> bool:
        return jobs.mark_retry(job_id, attempts, error, delay, db_path=self.db_path)

    def renew_lease(self, job_id: int, attempts: int, lease_seconds: float) -> bool:
        return jobs.renew_lease(job_id, attempts, lease_seconds, db_path=self.db_path)

    def recover_expired_leases(self, max_attempts: int) -> int:
        return jobs.recover_expired_leases(max_attempts, db_path=self.db_path)

    def expire_idempotency_keys(self, ttl_hours: float) -> int:
        return jobs.expire_idempotency_keys(db_path=self.db_path, key_ttl_hours=ttl_hours)
    
class PostgresJobStore:
    def __init__(self, dsn: str):
        self.dsn = dsn
        initialize_postgres(dsn)
        
    def _connect(self) -> psycopg.Connection[DictRow]:
        return psycopg.connect(self.dsn,row_factory=dict_row) #pyright: ignore

        
    def get_job(self, job_id: int) -> dict | None:
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM jobs WHERE id = %s", (job_id,)
            ).fetchone()
    
    def submit_job(self, job_type: str, payload: dict, idempotency_key: str | None = None) -> int:
        with self._connect() as conn:
            row = conn.execute(
                """INSERT INTO jobs (type, payload, idempotency_key) VALUES (%s, %s, %s) 
                ON CONFLICT (idempotency_key) 
                DO NOTHING RETURNING id""", 
                (job_type, json.dumps(payload) if isinstance(payload, dict) else payload, idempotency_key),
            ).fetchone()
            
            if row is not None:
                return row["id"]
            
            existing = conn.execute(
                "SELECT id, type, payload FROM jobs WHERE idempotency_key = %s", (idempotency_key,),
            ).fetchone()
            
            if existing is None:
                raise RuntimeError("insert was skipped but no existing job found")
            if existing["type"] != job_type or json.loads(existing[
                "payload"]) != payload:
                raise ValueError("idempotency key already used with a differnt type or payload")
            return existing["id"]
    
    def claim_job(self, lease_seconds: float) -> dict | None:
        with self._connect() as conn:
            return conn.execute(
                """
                UPDATE jobs
                SET status = 'running',
                    attempts = attempts + 1,
                    lease_expires_at = now() + make_interval(secs => %s)
                WHERE id = (
                    SELECT id FROM jobs
                    WHERE status = 'pending' AND run_at <= now()
                    ORDER BY run_at, id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING *
                """,
                (lease_seconds,),
            ).fetchone()
    
    def mark_completed(self, job_id: int, attempts: int, result: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'completed', result = %s, last_error = NULL,
                    lease_expires_at = NULL
                WHERE id = %s AND status = 'running' AND attempts = %s
                """,
                (result, job_id, attempts),
            )
            return cur.rowcount == 1

    def mark_failed(self, job_id: int, attempts: int, error: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'failed', last_error = %s, lease_expires_at = NULL
                WHERE id = %s AND status = 'running' AND attempts = %s
                """,
                (error, job_id, attempts),
            )
            return cur.rowcount == 1

    def mark_retry(self, job_id: int, attempts: int, error: str, delay: float) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET status = 'pending', last_error = %s, lease_expires_at = NULL,
                    run_at = now() + make_interval(secs => %s)
                WHERE id = %s AND status = 'running' AND attempts = %s
                """,
                (error, delay, job_id, attempts),
            )
            return cur.rowcount == 1

    def renew_lease(self, job_id: int, attempts: int, lease_seconds: float) -> bool:
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE jobs
                SET lease_expires_at = now() + make_interval(secs => %s)
                WHERE id = %s AND status = 'running' AND attempts = %s
                """,
                (lease_seconds, job_id, attempts),
            )
            return cur.rowcount == 1

    def recover_expired_leases(self, max_attempts: int) -> int:
        with self._connect() as conn:
            failed = conn.execute(
                """
                UPDATE jobs
                SET status = 'failed', lease_expires_at = NULL,
                    last_error = 'LeaseExpired: worker did not finish in time'
                WHERE status = 'running' AND lease_expires_at <= now()
                AND attempts >= %s
                """,
                (max_attempts,),
            ).rowcount
            retried = conn.execute(
                """
                UPDATE jobs
                SET status = 'pending', lease_expires_at = NULL, run_at = now(),
                    last_error = 'LeaseExpired: worker did not finish in time'
                WHERE status = 'running' AND lease_expires_at <= now()
                AND attempts < %s
                """,
                (max_attempts,),
            ).rowcount
            return failed + retried

    def expire_idempotency_keys(self, ttl_hours: float) -> int:
        with self._connect() as conn:
            return conn.execute(
                """
                UPDATE jobs SET idempotency_key = NULL
                WHERE idempotency_key IS NOT NULL
                AND status IN ('completed', 'failed')
                AND created_at < now() - (%s::float8 * interval '1 hour')
                """,
                (ttl_hours,),
            ).rowcount
    