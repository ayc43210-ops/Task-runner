# Task Runner

A lightweight background job queue, built from scratch to learn how systems like Celery, RQ, and BullMQ work. Clients submit jobs over HTTP, separate worker processes execute them, and the system handles retries, crashed workers, and duplicate submissions.

This is a learning project, not a production system. See [Limitations](#limitations) for what it does and does not guarantee.

## Features

- **HTTP API** (FastAPI): submit jobs, check status and results.
- **Independent worker processes** that claim jobs atomically, so multiple workers can run at once without taking the same job.
- **Retries with exponential backoff**, a retry limit, and a distinction between permanent and retryable errors.
- **Crash recovery**: each running job holds a time-limited lease. A heartbeat renews it while the job runs, and an expired lease means the worker died, so the job is recovered.
- **Idempotency keys** on submission, so a client that retries a request does not create a duplicate job.
- **Two storage backends** behind one interface: SQLite and PostgreSQL (`FOR UPDATE SKIP LOCKED`), checked by the same contract tests.
- **Graceful shutdown**: the first SIGINT/SIGTERM lets the current job finish, a second one exits immediately.
- **Safe by construction**: jobs name a registered handler and carry data only. Clients can never send code.

## Architecture

```mermaid
flowchart LR
    Client -->|POST /jobs| API
    API -->|submit_job| Store[(Job store<br/>SQLite or PostgreSQL)]
    W1[Worker 1] -->|claim / renew / mark_*| Store
    W2[Worker 2] -->|claim / renew / mark_*| Store
    W1 --> H[Handler registry]
    W2 --> H
    Client -->|GET /jobs/id| API
    API -->|get_job| Store
```

- The **API never executes jobs.** It validates, records, and returns.
- The **store** is the single source of truth for job state. Workers pull jobs by atomically claiming them; nothing is pushed.
- Every process in a deployment must point at the **same backend**.

### Job lifecycle

| State | Meaning |
|---|---|
| `pending` | Waiting to be claimed (a retry is a `pending` job with a future `run_at`) |
| `running` | Claimed by a worker, holding a lease |
| `completed` | Finished successfully (terminal) |
| `failed` | Permanent error, or retries exhausted (terminal) |

A failed *attempt* is not a state: it sends the job back to `pending` with a backoff delay, or to `failed` if the error is permanent or attempts are used up.

| Transition | Owner |
|---|---|
| (new) → `pending` | API |
| `pending` → `running` | Worker (atomic claim) |
| `running` → `completed` / `pending` / `failed` | Worker |
| `running` → `pending` / `failed` (expired lease) | Recovery, run periodically by every worker |

## Delivery semantics

**The queue provides at-least-once delivery. It does not provide exactly-once.**

If a worker performs a side effect (sends an email, writes a file) and is killed before it records success, the job will run again. That cannot be prevented, because from the outside a crash before and after the side effect look identical. What the system does instead:

- **Fencing:** every result write is conditional on the attempt number (`WHERE status='running' AND attempts=?`), so a slow worker whose job was recovered cannot overwrite the newer attempt's result. This prevents duplicate *results*, not duplicate *side effects*.
- **Idempotent handlers:** handlers are expected to tolerate running twice. The `write_to_file_and_sleep` demo handler does this with a request id.

### Reproducible demonstration

`tests/test_crash_recovery.py` starts a real worker process, kills it with `kill -9` while a job is running, starts a second worker, and checks that the job completes with `attempts == 2`. The side-effect version of the test shows the demo handler's file with two lines when the handler is not idempotent, and one line when it is.

```bash
uv run pytest tests/test_crash_recovery.py -v
```

## Getting started

### Quickest way: Docker Compose

Requires Docker with the Compose plugin.

```bash
cp .env.example .env        # then edit .env and set POSTGRES_PASSWORD
docker compose up --build
```

This starts PostgreSQL, the API on <http://127.0.0.1:8000/docs>, and two worker containers.
Stop with Ctrl+C; `docker compose down` removes the containers (add `-v` to delete the database too).

Requires Python 3.14 and [uv](https://docs.astral.sh/uv/).

```bash
git clone <https://github.com/ayc43210-ops/Task-runner>
cd <Task-runner>
uv sync
uv run pytest
```

### Run with SQLite (no setup)

```bash
# terminal 1: API
uv run uvicorn task_runner.api:app

# terminal 2: worker
uv run python -m task_runner.worker
```

Then open <http://127.0.0.1:8000/docs>, call `POST /jobs` with:

```json
{"type": "sleep", "payload": {"seconds": 2}}
```

and watch the worker log it being claimed and completed. Use `GET /jobs/{id}` to read the status.

### Run with PostgreSQL

Create a role and database, and put the connection string in a `.env` file (which must be git-ignored):

```
TASKRUNNER_PG_DSN=postgresql://taskrunner:<password>@localhost:5432/taskrunner
```

```bash
# API
TASKRUNNER_BACKEND=postgres uv run --env-file .env uvicorn task_runner.api:app

# worker (run as many as you like)
uv run --env-file .env python -m task_runner.worker --backend postgres
```

The Postgres tests are skipped automatically when `TASKRUNNER_PG_DSN` is not set. To include them:

```bash
uv run --env-file .env pytest
```

## Configuration

Worker flags:

| Flag | Default | Meaning |
|---|---|---|
| `--backend` | `sqlite` | `sqlite` or `postgres` |
| `--db-path` | `data/` file | SQLite database file |
| `--poll-interval` | `1.0` | Seconds to wait when the queue is empty |
| `--lease-seconds` | `30` | How long a claim lasts without a heartbeat |
| `--recovery-interval` | `10` | Seconds between abandoned-job recovery passes |
| `--idempotency-ttl-hours` | `24` | How long idempotency keys are remembered |

Environment variables: `TASKRUNNER_BACKEND` (API backend), `TASKRUNNER_PG_DSN` (Postgres connection string), `DEMO_DIR` (folder the demo file-writing handler may use).

## Project layout

```
src/task_runner/
  api.py        FastAPI app (submit and status endpoints)
  worker.py     worker loop, heartbeat, graceful shutdown
  storage.py    JobStore interface, SQLite and Postgres implementations
  jobs.py       SQLite queries
  database.py   SQLite connection and schema
  handler.py    handler registry and example handlers
  retry.py      backoff, retry limit, PermanentError
  states.py     job states and legal transitions
tests/          unit tests, API tests, cross-backend contract tests, crash tests
```

## Testing

- Unit tests for states, backoff, handlers, and claiming (including a race test with concurrent threads).
- API tests with an injected store.
- A **contract suite** that runs the same tests against SQLite and PostgreSQL.
- Subprocess tests that start real workers and `kill -9` them.

Every test that guards a behavior was checked by temporarily breaking the code and confirming the test fails.

## Limitations

Stated plainly, so nothing here is oversold:

- **At-least-once, not exactly-once.** See above. Handlers must be idempotent.
- **No performance numbers yet.** Throughput, queue wait time, and failure rate have not been measured, so no claims are made about them.
- **No authentication or rate limiting** on the API.
- **Single machine only.** No multi-machine deployment has been tested.
- **No Redis backend.** Redis was evaluated on paper only. [VERIFY: update if you write the comparison.]
- **Lease timing:** SQLite timestamps have one-second resolution, so leases shorter than about two seconds are unreliable on that backend.
- **Idempotency keys expire based on job creation time**, not completion time.
- **Force-quit leaves a job in `running`** until its lease expires and another worker recovers it.
- **Postgres timestamps** come back in the session's time zone. They represent the correct instant but are not normalized to UTC yet.
- **Not covered by automated tests:** [VERIFY: list anything you did not test on Postgres, for example the crash test.]
- **No CI yet:**
- **Payload size limits** [VERIFY: state whether the API limits the size of a job's payload.]

## Future work

- Measure throughput, queue wait time, and retry/failure rates, and document the test conditions.
- GitHub Actions CI and a Docker Compose setup with Postgres.
- Structured JSON logging and a `/metrics` endpoint.
- Typer-based CLI for submitting jobs and inspecting failed ones.
- Redis backend comparison.