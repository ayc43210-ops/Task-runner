import os

import psycopg
import pytest

from task_runner.storage import PostgresJobStore, SQLiteJobStore


@pytest.fixture(params=["sqlite", "postgres"])
def store(request, tmp_path):
    if request.param == "sqlite":
        return SQLiteJobStore(tmp_path / "test.db")
    dsn = os.environ.get("TASKRUNNER_PG_DSN")
    if dsn is None:
        pytest.skip("TASKRUNNER_PG_DSN is not set")
    pg = PostgresJobStore(dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE jobs RESTART IDENTITY")
    return pg

def test_mark_completd(store):
    job_id = store.submit_job("job",{"ab":12},"k1")
    job = store.claim_job(30.0)
    
    assert job is not None

    assert store.mark_completed(job_id,job["attempts"]+5,"completed") is False
    
    
def retry_hides_the_job(store):
    job_id = store.submit_job("job",{},"k1")
    job = store.claim_job(30.0)
    
    assert job is not None
    
    assert store.mark_retry(job_id,job["attempts"],"error",60) is True
    
    assert store.claim_job(30.0) is None


def test_recovery_returns_job_to_pending(store) -> None:
    job_id = store.submit_job("job", {})
    first = store.claim_job(-5)  # lease already expired
    assert first is not None
    assert first["attempts"] == 1

    assert store.recover_expired_leases(max_attempts=3) == 1

    second = store.claim_job(30.0)
    assert second is not None
    assert second["id"] == job_id
    assert second["attempts"] == 2


def test_recovery_fails_job_when_attempts_exhausted(store) -> None:
    job_id = store.submit_job("job", {})
    assert store.claim_job(-5) is not None

    assert store.recover_expired_leases(max_attempts=1) == 1

    assert store.claim_job(30.0) is None  # nothing left to claim
    job = store.get_job(job_id)
    assert job is not None
    assert job["status"] == "failed"