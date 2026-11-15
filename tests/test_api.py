import os
from pathlib import Path

import psycopg
import pytest
from fastapi.encoders import jsonable_encoder
from fastapi.testclient import TestClient

from task_runner.api import app, get_store
from task_runner.database import get_connection, initialize_database
from task_runner.storage import JobStore, PostgresJobStore, SQLiteJobStore
from tests.helpers import count_jobs


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "test.db"
    initialize_database(path)
    return path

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

@pytest.fixture
def client(store: JobStore):
    app.dependency_overrides[get_store] = lambda: store
    yield TestClient(app)
    app.dependency_overrides.clear()

def test_create_job(client, store,db_path):
    response = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})
    
    assert response.status_code == 201
    
    job_id = response.json()["id"]
    job = store.get_job(job_id)  # Removed db_path argument
    
    assert job is not None
    assert job["type"] == "sleep"
    assert job["status"] == "pending"
    
    with get_connection(db_path):
        count = count_jobs(store)
    assert count == 1
    
def test_unknown_job_types(client, store,db_path):
    response = client.post("/jobs", json={"type": "ablablablabla", "payload": {"seconds": 5}, "idempotency_key": "k28"})
    
    assert response.status_code == 422
    assert response.json() == {"detail": "unknown job type"}
    
    with get_connection(db_path):
        count = count_jobs(store)
    assert count == 0
     
def test_retrieve_jobs(client, store): 
    response = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})
   
    assert response.status_code == 201
   
    job_id = response.json()["id"]
    
    job = store.get_job(job_id) 
   
    res = client.get(f"/jobs/{job_id}")
   
    assert res.status_code == 200
    assert res.json() == jsonable_encoder(job)
   
def test_wrong_job_id_raises_error(client):
    response = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})

    assert response.status_code == 201
    
    job_id = response.json()["id"] + 1
    
    res = client.get(f"/jobs/{job_id}")
    
    assert res.status_code == 404
    assert res.json() == {"detail": "no job with matching id"}

def test_same_key_and_same_type_payload_returns_same_id(client):
    res1 = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})
    
    assert res1.status_code == 201
    
    job_id1 = res1.json()["id"]
    
    res2 = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})
    
    assert res2.status_code == 201
    
    job_id2 = res2.json()["id"]
    assert job_id1 == job_id2
    
def test_same_key_different_type_or_payload_raises_error(client):
    res1 = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 5}, "idempotency_key": "k1"})
        
    assert res1.status_code == 201
        
    res2 = client.post("/jobs", json={"type": "sleep", "payload": {"seconds": 9}, "idempotency_key": "k1"})
        
    assert res2.status_code == 409
    
    assert res2.json() == {"detail": "a job with similar key already exists"}