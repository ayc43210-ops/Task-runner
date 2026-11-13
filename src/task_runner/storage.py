from pathlib import Path
from typing import Protocol

from task_runner import jobs
from task_runner.database import DB_PATH, initialize_database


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