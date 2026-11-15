import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from task_runner.database import get_connection, initialize_database
from task_runner.jobs import (
    claim_job,
    expire_idempotency_keys,
    get_job,
    mark_retry,
    recover_expired_leases,
    renew_lease,
    submit_job,
)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "test.db"
    initialize_database(path)
    return path

def count_sql_jobs(db_path:Path):
    with get_connection(db_path) as conn:
        return conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        
def test_submit_and_retrieve_job(db_path: Path) -> None:
    job_id = submit_job("generate_report", {"report_id": 42}, db_path=db_path)

    job = get_job(job_id, db_path=db_path)

    assert job is not None
    assert job["id"] == job_id
    assert job["status"] == "pending"


def test_get_nonexistent_job(db_path: Path) -> None:
    assert get_job(-1, db_path=db_path) is None


def test_only_one_thread_claims_a_job(db_path: Path) -> None:
    submit_job("generate_report", {}, db_path=db_path)
    barrier = threading.Barrier(8)

    def attempt() -> dict | None:
        barrier.wait()  # release all 8 threads at the same instant
        return claim_job(db_path=db_path)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(attempt) for _ in range(8)]
        results = [f.result() for f in futures]

    winners = [r for r in results if r is not None]
    assert len(winners) == 1


def test_multiple_threads_claim_multiple_jobs(db_path: Path) -> None:
    for name in ["a", "b", "c", "d", "e", "f", "g", "h"]:
        submit_job(name, {}, db_path=db_path)

    barrier = threading.Barrier(8)

    def attempt() -> dict | None:
        barrier.wait()
        return claim_job(db_path=db_path)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(attempt) for _ in range(8)]
        results = [f.result() for f in futures]

    winners = [r for r in results if r is not None]
    assert len(winners) == 8
    assert len({w["id"] for w in winners}) == 8  # all different jobs


def test_skip_future_jobs(db_path: Path) -> None:
    job_id = submit_job("do later", {}, db_path=db_path)
    with get_connection(db_path) as conn:
        conn.execute(
            "UPDATE jobs SET run_at = datetime('now', '+1 hour') WHERE id = ?",
            (job_id,),
        )

    assert claim_job(db_path=db_path) is None


def test_claims(db_path: Path) -> None:
    submit_job("job", {}, db_path=db_path)

    row = claim_job(db_path=db_path)

    assert row is not None
    assert row["status"] == "running"
    assert row["attempts"] == 1
    assert row["lease_expires_at"] is not None

def test_mark_retry(db_path: Path)->None:
    job_id = submit_job("job",{},db_path=db_path)
    claimed = claim_job(db_path=db_path)
    assert claimed is not None

    ok = mark_retry(job_id,claimed["attempts"],"ValueError: boom",60,db_path=db_path) 
    
    assert ok is True

    job = get_job(job_id,db_path=db_path)

    assert job is not None

    assert job["status"] == "pending"
    assert job["attempts"] == 1
    assert job["last_error"] == "ValueError: boom"

    assert claim_job(db_path=db_path) is None  # run_at is a minute away

def test_recovery_lease(db_path: Path)->None:
    job_id = submit_job("job",{},db_path)
    job = get_job(job_id,db_path)
    row = claim_job(db_path)

    assert row is not None

    assert row is not None
    assert row["status"] == "running"
    assert row["attempts"] == 1
    assert row["lease_expires_at"] is not None
    


    with get_connection(db_path) as conn:
        conn.execute("""
            UPDATE jobs SET lease_expires_at = datetime('now','-1 minute')
            WHERE id = ? AND status = 'running'
        """,(job_id,))

    recovered_jobs = recover_expired_leases(max_attempts=3,db_path=db_path)

    assert recovered_jobs == 1

    job = get_job(job_id,db_path=db_path)

    assert job is not None
    assert job["status"] == "pending"
    assert job["lease_expires_at"] is None
    assert job["last_error"] == "LeaseExpired: worker did not finish in time"

    row = claim_job(db_path)
    assert row is not None
    assert row["attempts"] == 2

def test_recovery_fails(db_path:Path)->None:
    job_id = submit_job("job",{},db_path)
    job = get_job(job_id,db_path)
    row = claim_job(db_path)
    
    assert row is not None
    
    assert row is not None
    assert row["status"] == "running"
    assert row["attempts"] == 1
    assert row["lease_expires_at"] is not None
        
    
    
    with get_connection(db_path) as conn:
        conn.execute("""
                UPDATE jobs SET lease_expires_at = datetime('now','-1 minute')
                WHERE id = ? AND status = 'running'
            """,(job_id,))
    
    recovered_jobs = recover_expired_leases(max_attempts=1,db_path=db_path)
    
    assert recovered_jobs == 1
    
    job = get_job(job_id,db_path=db_path)
    
    assert job is not None
    assert job["status"] == "failed"
    assert job["lease_expires_at"] is None
    assert job["last_error"] == "LeaseExpired: worker did not finish in time"
    
    assert claim_job(db_path) is None
    
def test_renew_lease(db_path:Path)->None:
    job_id = submit_job("job",{},db_path)
    row = claim_job(db_path)
    
    assert row is not None
    assert row["status"] == "running"
    assert row["attempts"] == 1
    
    assert(renew_lease(job_id,row["attempts"],120,db_path) is True)
    
    
    job = get_job(job_id,db_path)
    
    assert job is not None
    assert job["lease_expires_at"] > row["lease_expires_at"]  
    
    assert (renew_lease(job_id,5,10,db_path) is False)
    
    job2 = get_job(job_id,db_path)
    
    assert job2 is not None
    assert job2["lease_expires_at"] == job["lease_expires_at"]


def test_same_key_returns_same_job(db_path: Path) -> None:
    first = submit_job("a", {"x": 1}, db_path, idempotency_key="k1")
    second = submit_job("a", {"x": 1}, db_path, idempotency_key="k1")

    assert first == second
    assert count_sql_jobs(db_path) == 1


def test_different_key_creates_new_job(db_path: Path) -> None:
    first = submit_job("a", {"x": 1}, db_path, idempotency_key="k1")
    second = submit_job("a", {"x": 1}, db_path, idempotency_key="k2")

    assert first != second
    assert count_sql_jobs(db_path) == 2


def test_no_key_never_collides(db_path: Path) -> None:
    first = submit_job("a", {"x": 1}, db_path)
    second = submit_job("a", {"x": 1}, db_path)

    assert first != second
    assert count_sql_jobs(db_path) == 2


def test_same_key_different_payload_is_an_error(db_path: Path) -> None:
    submit_job("a", {"x": 1}, db_path, idempotency_key="k1")

    with pytest.raises(ValueError):
        submit_job("a", {"x": 2}, db_path, idempotency_key="k1")

    assert count_sql_jobs(db_path) == 1
    
def test_completed_or_failed_jobs_idempotency_key_get_expired(db_path:Path)->None:
    job_id = submit_job("job",{},db_path,idempotency_key="k1")
    
    with get_connection(db_path) as conn:
        conn.execute("UPDATE jobs SET created_at = datetime('now' ,'-48 hours') , status = 'completed' WHERE id = ?",(job_id,))
        
    assert expire_idempotency_keys(db_path) == 1
    job = get_job(job_id,db_path)
    
    assert job is not None
    assert job["status"] == "completed"
    assert job["idempotency_key"] is None
    
    new_id = submit_job("job",{},db_path,idempotency_key="k1")
    assert new_id != job_id
    
def test_pending_or_running_jobs_idempotency_keys_dont_expire(db_path:Path)->None:
    job_id = submit_job("job",{},db_path,idempotency_key="k1")
        
    with get_connection(db_path) as conn:
            conn.execute("UPDATE jobs SET created_at = datetime('now' ,'-48 hours') , status = 'pending' WHERE id = ?",(job_id,))
            
    assert expire_idempotency_keys(db_path) == 0
    job = get_job(job_id,db_path)
        
    assert job is not None
    assert job["idempotency_key"] == 'k1'
        
def test_get_job_decodes_payload(db_path):
    job_id = submit_job(
        "sleep",
        {"seconds": 5},
        db_path=db_path
    )

    job = get_job(job_id, db_path)

    assert job is not None
    assert job["payload"] == {"seconds": 5}
    assert isinstance(job["payload"], dict)


def test_get_pending_job_result_is_none(db_path):
    job_id = submit_job(
        "sleep",
        {"seconds": 5},
        db_path=db_path
    )

    job = get_job(job_id, db_path)

    assert job is not None
    assert job["result"] is None


def test_get_completed_job_decodes_result(db_path):
    job_id = submit_job(
        "sleep",
        {"seconds": 5},
        db_path=db_path
    )

    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE jobs
            SET status = 'completed', result = ?
            WHERE id = ?
            """,
            ('{"message": "done"}', job_id)
        )

    job = get_job(job_id, db_path)

    assert job is not None
    assert job["result"] == {"message": "done"}
    assert isinstance(job["result"], dict)


def test_get_job_decodes_empty_result(db_path):
    job_id = submit_job(
        "sleep",
        {"seconds": 5},
        db_path=db_path
    )

    with get_connection(db_path) as conn:
        conn.execute(
            """
            UPDATE jobs
            SET status = 'completed', result = ?
            WHERE id = ?
            """,
            ("{}", job_id)
        )

    job = get_job(job_id, db_path)

    assert job is not None
    assert job["result"] == {}
    assert isinstance(job["result"], dict)


def test_get_nonexistent_job_returns_none(db_path):
    job = get_job(999999, db_path)

    assert job is None