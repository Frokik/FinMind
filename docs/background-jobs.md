# Resilient Background Job Retry & Monitoring

FinMind persists asynchronous background jobs in the `background_jobs` table and executes them through a resilient retry engine with exponential backoff, dead-letter handling, stale-lease recovery, and Prometheus observability.

## Lifecycle & States

| State | Meaning |
|---|---|
| `PENDING` | Newly enqueued or replayed job waiting for `next_run_at`. |
| `RUNNING` | Currently executing inside a worker. |
| `RETRYING` | Previous attempt failed; scheduled for retry with exponential backoff. |
| `SUCCEEDED` | Completed successfully. |
| `DEAD_LETTER` | Exhausted `max_attempts`; preserved with `last_error` for inspection and manual replay. |

## Retry, Backoff & Recovery Policy

- **Idempotent Enqueue**: Passing an `idempotency_key` (e.g. `reminder:<id>`) prevents duplicate jobs from being enqueued for the same work item.
- **Exponential Backoff**: Retry delay is computed as `min(JOB_RETRY_MAX_DELAY_SECONDS, JOB_RETRY_BASE_DELAY_SECONDS * (JOB_RETRY_BACKOFF_FACTOR ** (attempt - 1)))`.
- **Stale Lease Recovery**: Jobs stuck in `RUNNING` longer than `JOB_STALE_RUNNING_TIMEOUT_SECONDS` are automatically transitioned to `RETRYING` (if attempts remain) or `DEAD_LETTER`.
- **Reminder Delivery Reliability**: `POST /reminders/run` enqueues due reminders as `reminder.send` jobs and only marks `Reminder.sent = True` when delivery succeeds.

## Monitoring & Management API

All endpoints require a valid JWT bearer token and are scoped to the authenticated user.

- `GET /jobs` — List jobs (optional query params: `status`, `job_type`, `limit`).
- `GET /jobs/summary` — Queue health summary (`total`, `due_now`, `success_rate`, `by_status`, `recent_failures`).
- `GET /jobs/<id>` — Inspect a single job's status, attempts, schedule, and `last_error`.
- `POST /jobs/run` — Process due `PENDING` / `RETRYING` jobs immediately (optional JSON body `{"limit": 50}`).
- `POST /jobs/<id>/replay` — Reset a `DEAD_LETTER` job back to `PENDING` for immediate re-execution.

## Configuration Environment Variables

| Variable | Default | Description |
|---|---|---|
| `JOB_DEFAULT_MAX_ATTEMPTS` | `3` | Maximum execution attempts before moving to `DEAD_LETTER`. |
| `JOB_RETRY_BASE_DELAY_SECONDS` | `30.0` | Initial retry delay in seconds. |
| `JOB_RETRY_BACKOFF_FACTOR` | `2.0` | Multiplier applied on each consecutive retry. |
| `JOB_RETRY_MAX_DELAY_SECONDS` | `3600.0` | Maximum cap on retry delay in seconds. |
| `JOB_STALE_RUNNING_TIMEOUT_SECONDS` | `300` | Seconds before a stuck `RUNNING` job is recovered. |
| `JOB_WORKER_ENABLED` | `false` | Enable background APScheduler polling worker. |
| `JOB_WORKER_POLL_SECONDS` | `15` | Polling interval in seconds when `JOB_WORKER_ENABLED=true`. |

## Prometheus Metrics (`/metrics`)

- `finmind_background_jobs_total{job_type,outcome}` — Counter for `enqueued`, `succeeded`, `retried`, `dead_letter`, `replayed`, `recovered`.
- `finmind_background_job_duration_seconds{job_type,outcome}` — Histogram of job execution durations.
- `finmind_background_jobs_queue_depth{status}` — Gauge of current jobs per status.
