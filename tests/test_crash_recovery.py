import os
import subprocess
import sys
from pathlib import Path

import pytest

from task_runner.database import initialize_database
from task_runner.storage import SQLiteJobStore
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

def test_crash_recovery(db_path:Path,store:SQLiteJobStore)->None:
    job_id = store.submit_job("sleep",{"seconds": 3})

    proc = subprocess.Popen(
        [sys.executable, "-m", "task_runner.worker",
        "--db-path", str(db_path),
        "--lease-seconds", "2",
        "--recovery-interval", "0.5",
        "--poll-interval", "0.1"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def start()->bool:
        job = store.get_job(job_id)
        return job is not None and job["status"]=="running"
    
    def ended()->bool:
        job = store.get_job(job_id)
        return job is not None and job["status"]=="completed"
    
    try:
        wait_until(start)
    finally:
        proc.kill()
        proc.wait()
        proc2 = subprocess.Popen(
                [sys.executable, "-m", "task_runner.worker",
                "--db-path", str(db_path),
                "--lease-seconds", "2",
                "--recovery-interval", "0.5",
                "--poll-interval", "0.1"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        try:
            
            wait_until(ended,timeout=15)
        finally:
            proc2.kill()
            proc2.wait()
    
    job  = store.get_job(job_id)
    assert job is not None
    assert job["status"]=="completed"
    assert job["attempts"] == 2
    
    assert job["last_error"] is None
    
    

def test_crash_causes_duplicate_side_effect(tmp_path: Path,db_path:Path,store:SQLiteJobStore)->None:
    job_id = store.submit_job("write_to_file",{"path": "file.txt","line":"yo!","request_id":"abcd123"})

    proc = subprocess.Popen(
        [sys.executable, "-m", "task_runner.worker",
        "--db-path", str(db_path),
        "--lease-seconds", "2",
        "--recovery-interval", "0.5",
        "--poll-interval", "0.1"],
        env={**os.environ, "DEMO_DIR": str(tmp_path)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    
    file = tmp_path / "file.txt"
    
    def wrote_once()->bool:
        return file.exists() and len(file.read_text().splitlines()) == 1
    
    def ended()->bool:
        job = store.get_job(job_id)
        return job is not None and job["status"]=="completed"
        
    try:
        wait_until(wrote_once)
        
    finally:
        proc.kill()
        proc.wait()
    proc2 = subprocess.Popen(
                [sys.executable, "-m", "task_runner.worker",
                "--db-path", str(db_path),
                "--lease-seconds", "2",
                "--recovery-interval", "0.5",
                "--poll-interval", "0.1"],
                env={**os.environ, "DEMO_DIR": str(tmp_path)},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
        )
    try:
        wait_until(ended,timeout=20)
    finally:
        proc2.kill()
        proc2.wait()
    
    job  = store.get_job(job_id)
    assert job is not None
    assert len(file.read_text().splitlines()) == 1
    assert job["attempts"] == 2
    
    assert job["last_error"] is None
    
   