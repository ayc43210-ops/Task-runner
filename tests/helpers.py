import time
from collections.abc import Callable

import psycopg

from task_runner.database import get_connection
from task_runner.storage import JobStore, PostgresJobStore, SQLiteJobStore


def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met before timeout")

def count_jobs(store: JobStore) -> int:
    if isinstance(store, PostgresJobStore):
        with psycopg.connect(store.dsn) as conn:
            row = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()
            if row is None:
                return 0
            return row[0]
    assert isinstance(store, SQLiteJobStore)
    with get_connection(store.db_path) as conn:
        return conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]