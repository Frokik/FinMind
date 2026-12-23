from datetime import datetime, timedelta

from app.extensions import db
from app.models import BackgroundJob, BackgroundJobStatus, Reminder, User
from app.services import jobs as job_service
from app.services import reminders as reminder_service


def test_compute_backoff_seconds_grows_and_caps():
    assert (
        job_service.compute_backoff_seconds(
            1, base_delay_seconds=10, backoff_factor=2, max_delay_seconds=50
        )
        == 10
    )
    assert (
        job_service.compute_backoff_seconds(
            2, base_delay_seconds=10, backoff_factor=2, max_delay_seconds=50
        )
        == 20
    )
    assert (
        job_service.compute_backoff_seconds(
            3, base_delay_seconds=10, backoff_factor=2, max_delay_seconds=50
        )
        == 40
    )
    assert (
        job_service.compute_backoff_seconds(
            4, base_delay_seconds=10, backoff_factor=2, max_delay_seconds=50
        )
        == 50
    )


def test_enqueue_job_idempotency_and_unknown_type(app_fixture):
    with app_fixture.app_context():
        job1, created1 = job_service.enqueue_job(
            job_type=job_service.REMINDER_SEND_JOB,
            payload={"reminder_id": 999},
            idempotency_key="rem-999",
        )
        db.session.commit()
        assert created1 is True

        job2, created2 = job_service.enqueue_job(
            job_type=job_service.REMINDER_SEND_JOB,
            payload={"reminder_id": 999},
            idempotency_key="rem-999",
        )
        assert created2 is False
        assert job2.id == job1.id

        try:
            job_service.enqueue_job(job_type="nonexistent.job")
            assert False, "Expected ValueError for unknown job type"
        except ValueError as exc:
            assert "Unknown background job type" in str(exc)


def test_reminder_run_retries_on_failure_dead_letters_and_replays(
    app_fixture, client, auth_header, monkeypatch
):
    send_at = (datetime.utcnow() - timedelta(minutes=5)).isoformat()
    created = client.post(
        "/reminders",
        json={
            "message": "Pay electric bill",
            "send_at": send_at,
            "channel": "user@example.com",
        },
        headers=auth_header,
    )
    assert created.status_code == 201
    reminder_id = created.get_json()["id"]

    # Configure short retry policy for deterministic testing.
    app_fixture.config["JOB_DEFAULT_MAX_ATTEMPTS"] = 2
    app_fixture.config["JOB_RETRY_BASE_DELAY_SECONDS"] = 60.0

    # Simulate delivery failure.
    monkeypatch.setattr(reminder_service, "send_reminder", lambda _r: False)

    # First run: attempt 1 fails -> RETRYING, reminder remains unsent.
    run1 = client.post("/reminders/run", headers=auth_header)
    assert run1.status_code == 200
    body1 = run1.get_json()
    assert body1["processed"] == 1
    assert body1["retried"] == 1
    assert body1["succeeded"] == 0
    assert body1["dead_letter"] == 0

    with app_fixture.app_context():
        rem = db.session.get(Reminder, reminder_id)
        assert rem.sent is False
        job = db.session.query(BackgroundJob).one()
        assert job.status == BackgroundJobStatus.RETRYING.value
        assert job.attempts == 1
        assert "delivery failed" in (job.last_error or "").lower()
        # Fast-forward next_run_at so attempt 2 is due now.
        job.next_run_at = datetime.utcnow() - timedelta(seconds=1)
        job_id = job.id
        db.session.commit()

    # Second run: attempt 2 fails -> DEAD_LETTER.
    run2 = client.post("/jobs/run", headers=auth_header)
    assert run2.status_code == 200
    body2 = run2.get_json()
    assert body2["processed"] == 1
    assert body2["dead_letter"] == 1

    detail = client.get(f"/jobs/{job_id}", headers=auth_header)
    assert detail.status_code == 200
    assert detail.get_json()["status"] == BackgroundJobStatus.DEAD_LETTER.value
    assert detail.get_json()["attempts"] == 2

    # Filter list endpoint by DEAD_LETTER.
    dlq_list = client.get("/jobs?status=DEAD_LETTER", headers=auth_header)
    assert dlq_list.status_code == 200
    assert len(dlq_list.get_json()) == 1

    # Replay dead-letter job after fixing delivery channel.
    monkeypatch.setattr(reminder_service, "send_reminder", lambda _r: True)
    replayed = client.post(f"/jobs/{job_id}/replay", headers=auth_header)
    assert replayed.status_code == 200
    assert replayed.get_json()["status"] == BackgroundJobStatus.PENDING.value
    assert replayed.get_json()["attempts"] == 0

    # Replaying a non-dead-letter job should return 400.
    bad_replay = client.post(f"/jobs/{job_id}/replay", headers=auth_header)
    assert bad_replay.status_code == 400

    # Run replayed job -> SUCCEEDED and reminder marked sent.
    run3 = client.post("/jobs/run", headers=auth_header)
    assert run3.status_code == 200
    assert run3.get_json()["succeeded"] == 1

    with app_fixture.app_context():
        rem = db.session.get(Reminder, reminder_id)
        assert rem.sent is True
        job = db.session.get(BackgroundJob, job_id)
        assert job.status == BackgroundJobStatus.SUCCEEDED.value


def test_stale_running_job_recovery(app_fixture):
    with app_fixture.app_context():
        user = User(email="stale@example.com", password_hash="hash")
        db.session.add(user)
        db.session.flush()

        now = datetime.utcnow()
        recoverable = BackgroundJob(
            user_id=user.id,
            job_type=job_service.REMINDER_SEND_JOB,
            payload="{}",
            status=BackgroundJobStatus.RUNNING.value,
            attempts=1,
            max_attempts=3,
            started_at=now - timedelta(seconds=600),
            next_run_at=now - timedelta(seconds=600),
        )
        exhausted = BackgroundJob(
            user_id=user.id,
            job_type=job_service.REMINDER_SEND_JOB,
            payload="{}",
            status=BackgroundJobStatus.RUNNING.value,
            attempts=3,
            max_attempts=3,
            started_at=now - timedelta(seconds=600),
            next_run_at=now - timedelta(seconds=600),
        )
        db.session.add_all([recoverable, exhausted])
        db.session.commit()

        recovered = job_service.recover_stale_jobs(
            now=now, stale_timeout_seconds=300, user_id=user.id
        )
        db.session.commit()
        assert recovered == 2

        db.session.refresh(recoverable)
        db.session.refresh(exhausted)
        assert recoverable.status == BackgroundJobStatus.RETRYING.value
        assert exhausted.status == BackgroundJobStatus.DEAD_LETTER.value
        assert "lease expired" in (recoverable.last_error or "").lower()


def test_monitoring_summary_user_isolation_and_prometheus_metrics(
    app_fixture, client, auth_header, monkeypatch
):
    monkeypatch.setattr(reminder_service, "send_reminder", lambda _r: False)
    send_at = (datetime.utcnow() - timedelta(minutes=2)).isoformat()
    created = client.post(
        "/reminders",
        json={
            "message": "Water bill",
            "send_at": send_at,
            "channel": "user@example.com",
        },
        headers=auth_header,
    )
    assert created.status_code == 201

    client.post("/reminders/run", headers=auth_header)

    summary_resp = client.get("/jobs/summary", headers=auth_header)
    assert summary_resp.status_code == 200
    summary = summary_resp.get_json()
    assert summary["total"] == 1
    assert summary["by_status"]["RETRYING"] == 1
    assert len(summary["recent_failures"]) == 1
    job_id = summary["recent_failures"][0]["id"]

    # Another user cannot view or replay this user's job.
    r_reg = client.post(
        "/auth/register",
        json={"email": "other@example.com", "password": "password123"},
    )
    assert r_reg.status_code in (200, 201)
    r_login = client.post(
        "/auth/login",
        json={"email": "other@example.com", "password": "password123"},
    )
    other_headers = {"Authorization": f"Bearer {r_login.get_json()['access_token']}"}
    assert client.get(f"/jobs/{job_id}", headers=other_headers).status_code == 404
    assert (
        client.post(f"/jobs/{job_id}/replay", headers=other_headers).status_code == 404
    )

    # Prometheus metrics endpoint exposes background job metrics.
    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    payload = metrics.get_data(as_text=True)
    assert "finmind_background_jobs_total" in payload
    assert "finmind_background_job_duration_seconds" in payload
    assert "finmind_background_jobs_queue_depth" in payload
