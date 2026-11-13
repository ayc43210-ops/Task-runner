import json
import threading
import time
from pathlib import Path

import pytest

from task_runner.database import get_connection, initialize_database
from task_runner.handler import Handler
from task_runner.retry import MAX_ATTEMPTS
from task_runner.storage import JobStore, SQLiteJobStore
from task_runner.worker import process_one, run_heartbeat, run_worker
from tests.helpers import wait_until


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "test.db"
    initialize_database(path)
    return path

@pytest.fixture
def store(db_path: Path) -> SQLiteJobStore:
    # Returns an initialized SQLiteJobStore pointing to our temporary test db
    return SQLiteJobStore(db_path)

def test_completed_job(store: JobStore) -> None:
    registry = {"ok": lambda payload: {"done": True}}
    job_id = store.submit_job("ok", {})
    assert process_one(registry,store) is True
    job = store.get_job(job_id)

    assert job is not None
    assert job["status"] == "completed"

    assert (job["result"]) == {"done": True}
    assert job["last_error"] is None


def test_job_with_unknown_type(store: JobStore) -> None:
    registry = {"known": lambda payload: {"abcd": True}}
    job_id = store.submit_job("mystery", {})
    assert process_one(registry, store) is True
    job = store.get_job(job_id)

    assert job is not None
    assert job["status"] == "failed"
    assert job["attempts"] == 1
    assert job["last_error"] == "UnknownJobType: mystery"
    assert job["result"] is None


def test_handler_fails(store: JobStore) -> None:
    def boom(payload: dict) -> dict:
        raise ValueError("bad input")

    registry = {"boom": boom}
    job_id = store.submit_job("boom", {})

    assert process_one(registry, store) is True

    job = store.get_job(job_id)

    assert job is not None

    assert job["status"] == "pending"
    assert job["attempts"] == 1
    assert job["last_error"] == "ValueError: bad input"
    assert job["result"] is None


def test_empty_queue_returns_false(store: SQLiteJobStore) -> None:
    assert process_one({}, store) is False
    assert store.claim_job(lease_seconds=30.0) is None


def test_stale_worker_cannot_overwrite_result(store: JobStore,db_path: Path) -> None:
    job_id = store.submit_job("ok", {})
    job = store.claim_job(30.0)
    assert job is not None
    old_attempts = job["attempts"]  # worker A's attempt number

    # simulate: lease expired, job was handed to another worker (attempt 2)
    with get_connection(db_path) as conn:
        conn.execute("UPDATE jobs SET attempts = attempts + 1 WHERE id = ?", (job_id,))

    # worker A wakes up late and tries to record its result
    ok = store.mark_completed(job_id, old_attempts, json.dumps({"late": True}))

    assert ok is False
    after = store.get_job(job_id)
    assert after is not None
    assert after["status"] == "running"  # untouched
    assert after["result"] is None


def test_unserializable_result_marks_job_failed(store: SQLiteJobStore) -> None:
    def bad(payload: dict) -> dict:
        return {1, 2, 3}  # pyright: ignore[reportReturnType]

    registry: dict[str, Handler] = {"bad": bad}
    job_id = store.submit_job("bad", {})

    assert process_one(registry, store) is True

    job = store.get_job(job_id)
    assert job is not None
    assert job["status"] == "failed"
    assert "not JSON-serializable" in job["last_error"]


def test_worker_processes_jobs_then_stops(db_path,store: SQLiteJobStore):
    ids = [store.submit_job("ok", {}) for _ in range(3)]
    stop = threading.Event()
    t = threading.Thread(
        target=run_worker,
        args=({"ok": lambda p: {"done": True}}, stop, store,0.05),
    )
    t.start()

    def all_completed() -> bool:
        return all(
            (job := store.get_job(i)) is not None
            and job["status"] == "completed"
            for i in ids
        )

    wait_until(all_completed)
    stop.set()
    t.join(timeout=5)
    assert not t.is_alive()

def test_worker_survives_unexpected_error(monkeypatch: pytest.MonkeyPatch,store:SQLiteJobStore) -> None:
    calls: list[int] = []
    stop = threading.Event()

    def fake_process_one(registry: object, store: JobStore,lease_seconds: float = 30.0) -> bool:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("database exploded")
        stop.set()  # second call: tell the loop to stop
        return False

    monkeypatch.setattr("task_runner.worker.process_one", fake_process_one)

    run_worker({}, stop,store, poll_interval=0.01)

    assert len(calls) == 2


def test_job_fails_permanently_after_max_attempts(
    monkeypatch: pytest.MonkeyPatch, store:SQLiteJobStore
) -> None:
    monkeypatch.setattr("task_runner.worker.backoff_delay", lambda attempts: 0)

    def always_fails(payload: dict) -> dict:
        raise RuntimeError("nope")

    registry: dict[str, Handler] = {"flaky": always_fails}
    job_id = store.submit_job("flaky", {})

    for _ in range(MAX_ATTEMPTS):
        assert process_one(registry,store) is True

    job = store.get_job(job_id)
    assert job is not None
    assert job["status"] == "failed"
    assert job["attempts"] == MAX_ATTEMPTS
    assert job["last_error"] == "RuntimeError: nope"

    # nothing left to do
    assert process_one(registry,store) is False
    

def test_abandoned_job_is_recoverd_and_completed(store:SQLiteJobStore,db_path:Path)->None:
    job_id = store.submit_job("job",{})
    row = store.claim_job(30.0)
    
    assert row is not None
    
    assert row is not None
    assert row["status"] == "running"
    assert row["attempts"] == 1
    assert row["lease_expires_at"] is not None
    
    with get_connection(db_path) as conn:
        conn.execute("""
                UPDATE jobs SET lease_expires_at = datetime('now','-1 minute')
                WHERE id = ? AND status = 'running'
            """,(job_id,)
        )
        
    stop = threading.Event()
    t = threading.Thread(
            target=run_worker,
            args=({"job": lambda p: {}}, stop, store, 0.05,0.1),
        )
    t.start()
    
    def cond()->bool:
        current = store.get_job(job_id)
        return current is not None and current["status"]=="completed"
    try:
        wait_until(cond)
    finally:
        stop.set()
    t.join(timeout=5)
    assert not t.is_alive()
    
    job = store.get_job(job_id)
    assert job is not None
        
    
    assert job["attempts"] == 2
    assert job["last_error"] is None
    assert job["lease_expires_at"] is None
    assert job["status"] == "completed"
    
    
def test_heartbeat(store:SQLiteJobStore)->None:
    job_id = store.submit_job("job",{})
    row = store.claim_job(30.0)
    assert row is not None
    assert row["status"] == "running"
    assert row["lease_expires_at"] is not None
    assert row["attempts"] == 1
    
    lease_before = row["lease_expires_at"]
    
    stop = threading.Event()
    t = threading.Thread(
            target=run_heartbeat,
                args=(job_id,row["attempts"],stop,0.05,60, store),
            )
    t.start()
    
    def cond()->bool:
        job = store.get_job(job_id)
        return job is not None and job["lease_expires_at"] > lease_before
    try:
        wait_until(cond)
        
    finally:
        stop.set()
        
    t.join(timeout=5)
    assert not t.is_alive()
    
    job = store.get_job(job_id)
    assert job is not None
            
    assert job["attempts"] == 1
    assert job["status"] == "running"
    
def test_heartbeat_keeps_long_job_from_being_recovered(store:SQLiteJobStore) -> None:
    def slow(payload: dict) -> dict:
        time.sleep(3.5)
        return {"ok": True}

    job_id = store.submit_job("slow", {})
    t = threading.Thread(target=process_one, args=({"slow": slow}, store, 2, 0.2))
    t.start()

    recovered = 0
    deadline = time.monotonic() + 4.5
    while time.monotonic() < deadline:
        recovered += store.recover_expired_leases(MAX_ATTEMPTS)
        time.sleep(0.3)
    t.join(timeout=5)

    job = store.get_job(job_id)
    assert job is not None
    assert recovered == 0
    assert job["status"] == "completed"
    assert job["attempts"] == 1
    
def test_housekeeping_runs_on_a_timer(
    monkeypatch: pytest.MonkeyPatch, store:SQLiteJobStore
) -> None:
    calls: list[int] = []

    def fake_recover(max_attempts: int) -> int:
        calls.append(1)
        return 0

    monkeypatch.setattr(store,"recover_expired_leases", fake_recover)

    stop = threading.Event()
    t = threading.Thread(
        target=run_worker,
        args=({}, stop, store, 0.01, 60.0),  # poll 0.01s, recovery every 60s
    )
    t.start()
    time.sleep(0.5)  # a sleep is fine here: we're proving something did NOT happen again
    stop.set()
    t.join(timeout=5)

    assert len(calls) == 1  # once at startup, not on every loop pass