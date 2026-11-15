import argparse
import json
import logging
import signal
import threading
import time
from collections.abc import Mapping
from pathlib import Path

from task_runner.handler import REGISTRY, Handler
from task_runner.jobs import DB_PATH
from task_runner.retry import MAX_ATTEMPTS, PermanentError, backoff_delay
from task_runner.storage import JobStore, make_store

logger = logging.getLogger(__name__)

def run_heartbeat(
    job_id: int,
    attempts: int,
    stop: threading.Event,
    interval: float,
    lease_seconds: float,
    store: JobStore,
) -> None:
    while not stop.wait(interval):
        try:
            ok = store.renew_lease(job_id, attempts, lease_seconds)
        except Exception:
            logger.exception("heartbeat failed for job %s; will try again", job_id)
            continue
        if not ok:
            logger.warning("job %s no longer running under this attempt; heartbeat stopping", job_id)
            return

# keep the other imports; add PermanentError and run_heartbeat is in this file

def process_one(
    registry: Mapping[str, Handler],
    store: JobStore,
    lease_seconds: float = 30.0,
    heartbeat_interval: float | None = None,
   
) -> bool:
    """Claim and run one job. Returns False if the queue was empty."""
    job = store.claim_job(lease_seconds=lease_seconds)
    if job is None:
        return False

    job_id, attempts = job["id"], job["attempts"]
    logger.info("Claimed job %s of type %s", job_id, job["type"])

    handler = registry.get(job["type"])
    if handler is None:
        store.mark_failed(job_id, attempts, f"UnknownJobType: {job['type']}")
        return True

    # Renew the lease about 3 times per lease period, so two missed beats in a row are still survivable.
    interval = heartbeat_interval if heartbeat_interval is not None else lease_seconds / 3
    hb_stop = threading.Event()
    hb = threading.Thread(
        target=run_heartbeat,
        args=(job_id, attempts, hb_stop, interval, lease_seconds,store),
        daemon=True,
    )
    hb.start()

    try:
        try:
            result = handler(json.loads(job["payload"]))
            try:
                result_json = json.dumps(result)
            except TypeError as exc:
                raise PermanentError(f"result is not JSON-serializable: {exc}") from exc
        finally:
            hb_stop.set()          # always stop the heartbeat first
            hb.join(timeout=5)
    except Exception as exc:  # noqa: BLE001 - handlers may raise anything; record and continue
        error = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, PermanentError) or attempts >= MAX_ATTEMPTS:
            if store.mark_failed(job_id, attempts, error):
                logger.error("Job %s failed permanently: %s", job_id, error)
            else:
                logger.warning("Job %s failed, but this attempt no longer owns it.failure dropped",job_id,)
        else:
            delay = backoff_delay(attempts)
            if store.mark_retry(job_id, attempts, error, delay):
                logger.warning(
                    "Job %s failed (attempt %s of %s), retrying in %ss: %s",
                    job_id, attempts, MAX_ATTEMPTS, delay, error,
                )
            else:
                logger.warning("job %s failed, but this attempt no longer claims it; retry dropped",job_id)
    else:
        if store.mark_completed(job_id, attempts, result_json):
            logger.info("Job %s completed", job_id)
        else:
            logger.warning("Job %s finished, but this attempt no longer owns it; result dropped",job_id)

    return True

def run_worker(
        registry: Mapping[str,Handler],
        stop: threading.Event,
        store: JobStore,
        poll_interval: float = 1.0,
        recovery_interval: float = 10.0,
        lease_seconds: float = 30.0,
        key_expiry_interval: float = 3600.0,
        key_ttl_hours: float = 24.0,
        
    )->None:
    
    last_recovery = float("-inf")
    last_key_expiry = float("-inf")
    while not stop.is_set():
        try:
            did_work = process_one(registry, store, lease_seconds)
            now = time.monotonic()

            if now - last_recovery >= recovery_interval:
                recovered = store.recover_expired_leases(MAX_ATTEMPTS)
                last_recovery = now
                if recovered > 0:
                    logger.info("%s jobs recovered", recovered)

            if now - last_key_expiry >= key_expiry_interval:
                expired = store.expire_idempotency_keys(key_ttl_hours)
                last_key_expiry = now
                if expired > 0:
                    logger.info("%s idempotency keys expired", expired)
        except Exception:
            logger.exception("worker loop crashed; backing off")
            did_work = False
        if not did_work:
            stop.wait(poll_interval)

def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    

    stop = threading.Event()
    parser = argparse.ArgumentParser()
    parser.add_argument("--poll-interval",type = float,default=1.0)
    parser.add_argument("--db-path", type=Path, default=DB_PATH)
    parser.add_argument("--lease-seconds", type=float, default=30.0)
    parser.add_argument("--recovery-interval", type=float, default=10.0)
    parser.add_argument("--idempotency-ttl-hours", type=int, default=24)
    parser.add_argument("--backend", choices=["sqlite", "postgres"], default="sqlite")
    args = parser.parse_args()
    
    store = make_store(args.backend,args.db_path)
    
    logger.info("worker started")

    def request_stop(signum: int, _: object) -> None:
        if stop.is_set():
            logger.warning("second signal received, exiting immediately")
            raise SystemExit(1)
        logger.info("received signal %s, finishing current job", signum)
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    run_worker(
        REGISTRY,
        stop,
        store = store,
        poll_interval=args.poll_interval,
        recovery_interval=args.recovery_interval,
        lease_seconds=args.lease_seconds,
        key_ttl_hours=args.idempotency_ttl_hours,
    )


if __name__ == "__main__":
    main()
