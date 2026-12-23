import json
import logging
import time
from datetime import datetime, timedelta
from typing import Any, Callable

from flask import Flask, current_app
from sqlalchemy import func

from ..extensions import db
from ..models import BackgroundJob, BackgroundJobStatus, Reminder
from ..observability import (
    track_background_job_event,
    track_reminder_event,
    update_background_job_queue_metrics,
)
from . import reminders as reminder_service

logger = logging.getLogger("finmind.jobs")

JobHandler = Callable[[dict[str, Any]], Any]
_JOB_HANDLERS: dict[str, JobHandler] = {}

REMINDER_SEND_JOB = "reminder.send"


def register_job_handler(job_type: str, handler: JobHandler) -> None:
    """Register a callable handler for a background job type."""
    _JOB_HANDLERS[job_type] = handler


def get_job_handler(job_type: str) -> JobHandler | None:
    return _JOB_HANDLERS.get(job_type)


def _handle_send_reminder(payload: dict[str, Any]) -> None:
    reminder_id = payload.get("reminder_id")
    if reminder_id is None:
        raise ValueError("reminder_id is required in job payload")
    reminder = db.session.get(Reminder, int(reminder_id))
    if not reminder:
        raise ValueError(f"Reminder {reminder_id} not found")
    if reminder.sent:
        return
    delivered = reminder_service.send_reminder(reminder)
    if not delivered:
        track_reminder_event(
            event="delivery_failed", channel=reminder.channel, status="error"
        )
        raise RuntimeError(
            f"Reminder delivery failed for reminder_id={reminder.id} "
            f"channel={reminder.channel}"
        )
    reminder.sent = True
    track_reminder_event(event="sent", channel=reminder.channel, status="ok")


register_job_handler(REMINDER_SEND_JOB, _handle_send_reminder)


def compute_backoff_seconds(
    attempt: int,
    *,
    base_delay_seconds: float = 30.0,
    backoff_factor: float = 2.0,
    max_delay_seconds: float = 3600.0,
) -> float:
    """Compute bounded exponential backoff delay in seconds for a retry."""
    exponent = max(int(attempt) - 1, 0)
    raw = float(base_delay_seconds) * (float(backoff_factor) ** exponent)
    return min(float(max_delay_seconds), max(0.0, raw))


def _config_value(key: str, default: Any) -> Any:
    try:
        return current_app.config.get(key, default)
    except RuntimeError:
        return default


def enqueue_job(
    *,
    job_type: str,
    payload: dict[str, Any] | None = None,
    user_id: int | None = None,
    max_attempts: int | None = None,
    next_run_at: datetime | None = None,
    idempotency_key: str | None = None,
) -> tuple[BackgroundJob, bool]:
    """Enqueue a background job. Returns (job, created)."""
    if job_type not in _JOB_HANDLERS:
        raise ValueError(f"Unknown background job type: {job_type}")

    if idempotency_key:
        existing = (
            db.session.query(BackgroundJob)
            .filter_by(idempotency_key=idempotency_key)
            .first()
        )
        if existing is not None:
            return existing, False

    attempts_limit = (
        int(max_attempts)
        if max_attempts is not None
        else int(_config_value("JOB_DEFAULT_MAX_ATTEMPTS", 3))
    )
    if attempts_limit < 1:
        raise ValueError("max_attempts must be >= 1")

    job = BackgroundJob(
        user_id=user_id,
        job_type=job_type,
        payload=json.dumps(payload or {}, separators=(",", ":")),
        idempotency_key=idempotency_key,
        status=BackgroundJobStatus.PENDING.value,
        attempts=0,
        max_attempts=attempts_limit,
        next_run_at=next_run_at or datetime.utcnow(),
    )
    db.session.add(job)
    db.session.flush()
    track_background_job_event(job_type=job_type, outcome="enqueued")
    logger.info(
        "Enqueued background job id=%s type=%s user=%s max_attempts=%s",
        job.id,
        job.job_type,
        user_id,
        attempts_limit,
    )
    return job, True


def recover_stale_jobs(
    *,
    now: datetime | None = None,
    stale_timeout_seconds: int | None = None,
    user_id: int | None = None,
) -> int:
    """Recover jobs stuck in RUNNING past the stale timeout."""
    current_time = now or datetime.utcnow()
    timeout = (
        int(stale_timeout_seconds)
        if stale_timeout_seconds is not None
        else int(_config_value("JOB_STALE_RUNNING_TIMEOUT_SECONDS", 300))
    )
    cutoff = current_time - timedelta(seconds=timeout)
    query = db.session.query(BackgroundJob).filter(
        BackgroundJob.status == BackgroundJobStatus.RUNNING.value,
        BackgroundJob.started_at.isnot(None),
        BackgroundJob.started_at <= cutoff,
    )
    if user_id is not None:
        query = query.filter(BackgroundJob.user_id == user_id)

    stale_jobs = query.all()
    for job in stale_jobs:
        job.last_error = "Worker lease expired while job was RUNNING"
        job.updated_at = current_time
        if job.attempts < job.max_attempts:
            job.status = BackgroundJobStatus.RETRYING.value
            job.next_run_at = current_time
        else:
            job.status = BackgroundJobStatus.DEAD_LETTER.value
            job.completed_at = current_time
        track_background_job_event(job_type=job.job_type, outcome="recovered")
        logger.warning(
            "Recovered stale background job id=%s type=%s status=%s",
            job.id,
            job.job_type,
            job.status,
        )
    if stale_jobs:
        db.session.flush()
    return len(stale_jobs)


def execute_job(
    job: BackgroundJob,
    *,
    now: datetime | None = None,
    base_delay_seconds: float | None = None,
    backoff_factor: float | None = None,
    max_delay_seconds: float | None = None,
) -> str:
    """Execute one background job with retry & dead-letter transitions."""
    current_time = now or datetime.utcnow()
    handler = get_job_handler(job.job_type)
    job.status = BackgroundJobStatus.RUNNING.value
    job.attempts += 1
    job.started_at = current_time
    job.updated_at = current_time
    db.session.flush()

    started = time.perf_counter()
    try:
        if handler is None:
            raise ValueError(f"No handler registered for {job.job_type}")
        payload = json.loads(job.payload or "{}")
        handler(payload)
        elapsed = time.perf_counter() - started
        job.status = BackgroundJobStatus.SUCCEEDED.value
        job.completed_at = current_time
        job.last_error = None
        job.updated_at = current_time
        track_background_job_event(
            job_type=job.job_type,
            outcome="succeeded",
            duration_seconds=elapsed,
        )
        logger.info(
            "Background job succeeded id=%s type=%s attempts=%s",
            job.id,
            job.job_type,
            job.attempts,
        )
        return "succeeded"
    except Exception as exc:
        elapsed = time.perf_counter() - started
        job.last_error = str(exc)[:1000]
        job.updated_at = current_time
        if job.attempts < job.max_attempts:
            base = (
                base_delay_seconds
                if base_delay_seconds is not None
                else float(_config_value("JOB_RETRY_BASE_DELAY_SECONDS", 30.0))
            )
            factor = (
                backoff_factor
                if backoff_factor is not None
                else float(_config_value("JOB_RETRY_BACKOFF_FACTOR", 2.0))
            )
            max_delay = (
                max_delay_seconds
                if max_delay_seconds is not None
                else float(_config_value("JOB_RETRY_MAX_DELAY_SECONDS", 3600.0))
            )
            delay = compute_backoff_seconds(
                job.attempts,
                base_delay_seconds=base,
                backoff_factor=factor,
                max_delay_seconds=max_delay,
            )
            job.status = BackgroundJobStatus.RETRYING.value
            job.next_run_at = current_time + timedelta(seconds=delay)
            track_background_job_event(
                job_type=job.job_type,
                outcome="retried",
                duration_seconds=elapsed,
            )
            logger.warning(
                "Background job scheduled for retry id=%s type=%s "
                "attempt=%s/%s delay=%.2fs error=%s",
                job.id,
                job.job_type,
                job.attempts,
                job.max_attempts,
                delay,
                job.last_error,
            )
            return "retried"

        job.status = BackgroundJobStatus.DEAD_LETTER.value
        job.completed_at = current_time
        track_background_job_event(
            job_type=job.job_type,
            outcome="dead_letter",
            duration_seconds=elapsed,
        )
        logger.error(
            "Background job moved to dead-letter id=%s type=%s "
            "attempts=%s/%s error=%s",
            job.id,
            job.job_type,
            job.attempts,
            job.max_attempts,
            job.last_error,
        )
        return "dead_letter"


def process_due_jobs(
    *,
    limit: int = 50,
    user_id: int | None = None,
    now: datetime | None = None,
    base_delay_seconds: float | None = None,
    backoff_factor: float | None = None,
    max_delay_seconds: float | None = None,
) -> dict[str, int]:
    """Recover stale jobs, execute due jobs, and refresh queue metrics."""
    current_time = now or datetime.utcnow()
    recovered = recover_stale_jobs(now=current_time, user_id=user_id)

    query = db.session.query(BackgroundJob).filter(
        BackgroundJob.status.in_(
            [
                BackgroundJobStatus.PENDING.value,
                BackgroundJobStatus.RETRYING.value,
            ]
        ),
        BackgroundJob.next_run_at <= current_time,
    )
    if user_id is not None:
        query = query.filter(BackgroundJob.user_id == user_id)

    jobs = (
        query.order_by(BackgroundJob.next_run_at.asc(), BackgroundJob.id.asc())
        .limit(limit)
        .all()
    )

    counts = {
        "processed": 0,
        "succeeded": 0,
        "retried": 0,
        "dead_letter": 0,
        "recovered": recovered,
    }
    for job in jobs:
        outcome = execute_job(
            job,
            now=current_time,
            base_delay_seconds=base_delay_seconds,
            backoff_factor=backoff_factor,
            max_delay_seconds=max_delay_seconds,
        )
        counts["processed"] += 1
        counts[outcome] += 1

    db.session.commit()
    refresh_queue_depth_metrics()
    return counts


def replay_job(job: BackgroundJob, *, now: datetime | None = None) -> BackgroundJob:
    """Reset a DEAD_LETTER job back to PENDING for immediate re-execution."""
    if job.status != BackgroundJobStatus.DEAD_LETTER.value:
        raise ValueError("Only DEAD_LETTER jobs can be replayed")
    current_time = now or datetime.utcnow()
    job.status = BackgroundJobStatus.PENDING.value
    job.attempts = 0
    job.last_error = None
    job.started_at = None
    job.completed_at = None
    job.next_run_at = current_time
    job.updated_at = current_time
    db.session.commit()
    track_background_job_event(job_type=job.job_type, outcome="replayed")
    refresh_queue_depth_metrics()
    logger.info("Replayed dead-letter job id=%s type=%s", job.id, job.job_type)
    return job


def refresh_queue_depth_metrics() -> dict[str, int]:
    """Compute global counts by status and publish Prometheus gauges."""
    counts = {status.value: 0 for status in BackgroundJobStatus}
    rows = (
        db.session.query(BackgroundJob.status, func.count(BackgroundJob.id))
        .group_by(BackgroundJob.status)
        .all()
    )
    for status_name, count in rows:
        counts[str(status_name)] = int(count)
    update_background_job_queue_metrics(counts)
    return counts


def get_job_monitoring_summary(
    *, user_id: int | None = None, now: datetime | None = None
) -> dict[str, Any]:
    """Return structured job queue metrics and recent failures."""
    current_time = now or datetime.utcnow()
    counts = {status.value: 0 for status in BackgroundJobStatus}
    status_query = db.session.query(BackgroundJob.status, func.count(BackgroundJob.id))
    if user_id is not None:
        status_query = status_query.filter(BackgroundJob.user_id == user_id)
    for status_name, count in status_query.group_by(BackgroundJob.status).all():
        counts[str(status_name)] = int(count)

    due_query = db.session.query(func.count(BackgroundJob.id)).filter(
        BackgroundJob.status.in_(
            [
                BackgroundJobStatus.PENDING.value,
                BackgroundJobStatus.RETRYING.value,
            ]
        ),
        BackgroundJob.next_run_at <= current_time,
    )
    if user_id is not None:
        due_query = due_query.filter(BackgroundJob.user_id == user_id)
    due_now = int(due_query.scalar() or 0)

    failures_query = db.session.query(BackgroundJob).filter(
        BackgroundJob.status.in_(
            [
                BackgroundJobStatus.RETRYING.value,
                BackgroundJobStatus.DEAD_LETTER.value,
            ]
        ),
        BackgroundJob.last_error.isnot(None),
    )
    if user_id is not None:
        failures_query = failures_query.filter(BackgroundJob.user_id == user_id)
    recent_failures = (
        failures_query.order_by(BackgroundJob.updated_at.desc()).limit(10).all()
    )

    total = sum(counts.values())
    terminal = (
        counts[BackgroundJobStatus.SUCCEEDED.value]
        + counts[BackgroundJobStatus.DEAD_LETTER.value]
    )
    success_rate = (
        round(counts[BackgroundJobStatus.SUCCEEDED.value] / terminal, 4)
        if terminal > 0
        else 1.0
    )

    refresh_queue_depth_metrics()

    return {
        "total": total,
        "due_now": due_now,
        "success_rate": success_rate,
        "by_status": counts,
        "recent_failures": [serialize_job(job) for job in recent_failures],
    }


def serialize_job(job: BackgroundJob) -> dict[str, Any]:
    return {
        "id": job.id,
        "job_type": job.job_type,
        "payload": json.loads(job.payload or "{}"),
        "idempotency_key": job.idempotency_key,
        "status": job.status,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "next_run_at": (job.next_run_at.isoformat() if job.next_run_at else None),
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "completed_at": (job.completed_at.isoformat() if job.completed_at else None),
        "last_error": job.last_error,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "updated_at": job.updated_at.isoformat() if job.updated_at else None,
    }


def start_job_scheduler(app: Flask):
    """Start an APScheduler background worker when enabled by config."""
    if not app.config.get("JOB_WORKER_ENABLED", False):
        return None
    from apscheduler.schedulers.background import BackgroundScheduler

    poll_seconds = max(1, int(app.config.get("JOB_WORKER_POLL_SECONDS", 15)))
    scheduler = BackgroundScheduler(daemon=True)

    def _poll() -> None:
        with app.app_context():
            try:
                process_due_jobs()
            except Exception:
                logger.exception("Background job scheduler poll failed")

    scheduler.add_job(
        _poll,
        trigger="interval",
        seconds=poll_seconds,
        id="finmind_background_job_worker",
        replace_existing=True,
        max_instances=1,
    )
    scheduler.start()
    logger.info("Started background job scheduler with poll_seconds=%s", poll_seconds)
    return scheduler
