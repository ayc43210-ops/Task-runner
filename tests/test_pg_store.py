import os
import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from task_runner.storage import PostgresJobStore


@pytest.fixture
def pg_store() -> PostgresJobStore:
    dsn = os.environ.get("TASKRUNNER_PG_DSN")
    if dsn is None:
        pytest.skip("TASKRUNNER_PG_DSN is not set")
    store = PostgresJobStore(dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE jobs RESTART IDENTITY")
    return store

def count_jobs(pg_store: PostgresJobStore) -> int:
    with psycopg.connect(pg_store.dsn) as conn:
        row = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()
        if row is None:
            return 0
        return row[0]


def test_same_key_returns_same_job(pg_store) -> None:
    first = pg_store.submit_job("a", {"x": 1}, idempotency_key="k1")
    second = pg_store.submit_job("a", {"x": 1}, idempotency_key="k1")
    assert first == second
    assert count_jobs(pg_store) == 1


def test_different_key_creates_new_job(pg_store) -> None:
    first = pg_store.submit_job("a", {"x": 1}, idempotency_key="k1")
    second = pg_store.submit_job("a", {"x": 1}, idempotency_key="k2")
    assert first != second


def test_no_key_never_collides(pg_store) -> None:
    first = pg_store.submit_job("a", {"x": 1})
    second = pg_store.submit_job("a", {"x": 1})
    assert first != second
    assert count_jobs(pg_store) == 2


def test_same_key_different_payload_is_an_error(pg_store) -> None:
    pg_store.submit_job("a", {"x": 1}, idempotency_key="k1")
    with pytest.raises(ValueError):
        pg_store.submit_job("a", {"x": 2}, idempotency_key="k1")
    assert count_jobs(pg_store) == 1
    
def test_concurrent_claims_are_distinct(pg_store) -> None:
    for i in range(8):
        pg_store.submit_job("a", {"i": i})

    barrier = threading.Barrier(8)

    def attempt():
        barrier.wait()
        return pg_store.claim_job(lease_seconds=30)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: attempt(), range(8)))

    assert all(r is not None for r in results)
    assert len({r["id"] for r in results}) == 8