from flask import Blueprint, jsonify, request
from flask_jwt_extended import get_jwt_identity, jwt_required

from ..extensions import db
from ..models import BackgroundJob, BackgroundJobStatus
from ..services.jobs import (
    get_job_monitoring_summary,
    process_due_jobs,
    replay_job,
    serialize_job,
)

bp = Blueprint("jobs", __name__)

_VALID_STATUSES = {status.value for status in BackgroundJobStatus}


@bp.get("")
@jwt_required()
def list_jobs():
    uid = int(get_jwt_identity())
    status = request.args.get("status")
    job_type = request.args.get("job_type")
    limit_raw = request.args.get("limit", "50")
    try:
        limit = max(1, min(200, int(limit_raw)))
    except ValueError:
        return jsonify(error="limit must be an integer"), 400

    query = db.session.query(BackgroundJob).filter_by(user_id=uid)
    if status:
        status_upper = status.upper().strip()
        if status_upper not in _VALID_STATUSES:
            return jsonify(error="invalid status filter"), 400
        query = query.filter(BackgroundJob.status == status_upper)
    if job_type:
        query = query.filter(BackgroundJob.job_type == job_type.strip())

    jobs = (
        query.order_by(BackgroundJob.created_at.desc(), BackgroundJob.id.desc())
        .limit(limit)
        .all()
    )
    return jsonify([serialize_job(job) for job in jobs]), 200


@bp.get("/summary")
@jwt_required()
def jobs_summary():
    uid = int(get_jwt_identity())
    return jsonify(get_job_monitoring_summary(user_id=uid)), 200


@bp.get("/<int:job_id>")
@jwt_required()
def get_job(job_id: int):
    uid = int(get_jwt_identity())
    job = db.session.get(BackgroundJob, job_id)
    if not job or job.user_id != uid:
        return jsonify(error="not found"), 404
    return jsonify(serialize_job(job)), 200


@bp.post("/run")
@jwt_required()
def run_due_jobs():
    uid = int(get_jwt_identity())
    data = request.get_json(silent=True) or {}
    limit_raw = data.get("limit", 50)
    try:
        limit = max(1, min(200, int(limit_raw)))
    except (TypeError, ValueError):
        return jsonify(error="limit must be an integer"), 400
    summary = process_due_jobs(limit=limit, user_id=uid)
    return jsonify(summary), 200


@bp.post("/<int:job_id>/replay")
@jwt_required()
def replay_dead_letter_job(job_id: int):
    uid = int(get_jwt_identity())
    job = db.session.get(BackgroundJob, job_id)
    if not job or job.user_id != uid:
        return jsonify(error="not found"), 404
    try:
        replayed = replay_job(job)
    except ValueError as exc:
        return jsonify(error=str(exc)), 400
    return jsonify(serialize_job(replayed)), 200
