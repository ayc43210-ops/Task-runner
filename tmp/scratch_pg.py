import os
import psycopg
from task_runner.postgres_store import initialize_postgres

dsn = os.environ["TASKRUNNER_PG_DSN"]

initialize_postgres(dsn)