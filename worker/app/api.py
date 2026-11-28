"""인증된 상태 확인과 작업 등록·조회·취소 API."""

import os
import sqlite3
import re
from flask import Blueprint, current_app, jsonify, request, abort, Response
from .jobs import ConflictError, STATUSES, validate_payload
from .events import StreamLimitError


api = Blueprint('api', __name__, url_prefix='/api/v1')


@api.post('/update')
def update_worker():
    try:
        result = current_app.extensions['worker_updates'].receive(request.get_json(silent=True))
        return jsonify(result), 202
    except ValueError as exc:
        return jsonify(error={'code': 'invalid_update', 'message': str(exc)}), 400


@api.get('/config')
def get_configuration():
    version = request.args.get('version')
    if version is not None:
        if not re.fullmatch(r'[0-9]{1,10}', version) or not 1 <= int(version) <= 2**31-1:
            return jsonify(error={'code': 'invalid_request', 'message': '설정 버전이 유효하지 않습니다.'}), 400
        version = int(version)
    try:
        return jsonify(current_app.extensions['worker_configurations'].get(version))
    except ValueError:
        abort(404)


@api.put('/config')
def put_configuration():
    try:
        result = current_app.extensions['worker_configurations'].update(request.get_json(silent=True))
    except ConflictError as exc:
        return jsonify(error={'code': 'conflict', 'message': str(exc)}), 409
    except ValueError as exc:
        return jsonify(error={'code': 'invalid_request', 'message': str(exc)}), 400
    current_app.extensions['worker_runner'].notify()
    return jsonify(result)


@api.get('/health')
def health():
    settings = current_app.extensions['worker_settings']
    available = (settings.rclone_binary.is_file() and os.access(settings.rclone_binary, os.X_OK)
                 and settings.rclone_config.is_file() and os.access(settings.rclone_config, os.R_OK))
    database_available = True
    try:
        counts = current_app.extensions['worker_database'].counts()
    except (sqlite3.Error, OSError):
        current_app.logger.warning('상태 확인 중 작업 저장소에 접근하지 못했습니다.')
        database_available = False
        counts = {'active_jobs': None, 'queued_jobs': None}
    healthy = available and database_available and not current_app.extensions['worker_runner'].failure
    return jsonify(
        status='ok' if healthy else 'degraded', version=current_app.config['WORKER_VERSION'],
        self_update=bool(current_app.extensions['worker_updates'].callback),
        update=current_app.extensions['worker_updates'].status(),
        rclone_available=available, database_available=database_available, **counts,
    ), 200 if healthy else 503


@api.post('/jobs')
def create_job():
    try:
        updates = current_app.extensions['worker_updates']
        with updates.lock:
            if updates.busy:
                return jsonify(error={'code': 'updating', 'message': '워커 업데이트 중입니다. 기존 작업 종료 후 다시 등록해주세요.'}), 503
            data = validate_payload(request.get_json(silent=True), current_app.extensions['worker_settings'])
            job = current_app.extensions['worker_jobs'].submit(data)
    except ConflictError as exc:
        return jsonify(error={'code': 'conflict', 'message': str(exc)}), 409
    except ValueError as exc:
        return jsonify(error={'code': 'invalid_request', 'message': str(exc)}), 400
    current_app.extensions['worker_runner'].notify()
    return jsonify(job), 202


@api.post('/session/reset')
def reset_session():
    try:
        updates = current_app.extensions['worker_updates']
        with updates.lock:
            if updates.busy:
                return jsonify(error={'code': 'updating', 'message': '워커 업데이트 완료 후 세션을 확인해주세요.'}), 503
            payload = request.get_json(silent=True)
            if not isinstance(payload, dict) or set(payload) != {'session_id'}:
                raise ValueError('session_id 하나만 지정해주세요.')
            result = current_app.extensions['worker_jobs'].reset_session(payload['session_id'])
    except ConflictError as exc:
        return jsonify(error={'code': 'session_busy', 'message': str(exc)}), 409
    except ValueError as exc:
        return jsonify(error={'code': 'invalid_request', 'message': str(exc)}), 400
    return jsonify(result)


@api.get('/jobs/<job_id>')
def get_job(job_id):
    store = current_app.extensions['worker_jobs']
    job = store.get(job_id)
    if job is None:
        reason = 'tombstoned' if store.is_tombstoned(job_id) else 'unknown'
        message = ('작업 기록은 없으며 재접수 방지 ID가 있습니다. 완료 또는 ACK 여부를 뜻하지 않습니다.'
                   if reason == 'tombstoned' else '해당 작업 기록을 찾을 수 없습니다.')
        return jsonify(error={'code': 'job_not_found', 'reason': reason, 'message': message}), 404
    return jsonify(job)


@api.post('/jobs/<job_id>/ack')
def acknowledge_job(job_id):
    try:
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or set(payload) != {'session_id'}:
            raise ValueError('결과를 확정한 작업의 session_id를 지정해주세요.')
        result = current_app.extensions['worker_jobs'].acknowledge(job_id, payload['session_id'])
    except ConflictError as exc:
        return jsonify(error={'code': 'conflict', 'message': str(exc)}), 409
    except ValueError as exc:
        return jsonify(error={'code': 'invalid_request', 'message': str(exc)}), 400
    if result is None:
        return jsonify(error={'code': 'not_found', 'message': '확인된 작업 또는 차단 ID가 없습니다.'}), 404
    # 업데이트 draining 중에도 이미 종료된 작업의 승인·조회는 계속 허용한다.
    return jsonify(result)


@api.post('/jobs/<job_id>/source')
def supply_source(job_id):
    try:
        payload = request.get_json(silent=True)
        if (not isinstance(payload, dict) or set(payload) - {'allow_rclone_fallback'} not in
                ({'session_id', 'source_files'}, {'session_id', 'error_message'}, {'session_id', 'fallback_source'}) or
                type(payload.get('allow_rclone_fallback', False)) is not bool):
            raise ValueError('현재 세션과 요청한 소스 파일 또는 발급 오류를 지정해주세요.')
        source = payload.get('fallback_source')
        if source is not None and (not isinstance(source, str) or len(source) > 4096):
            raise ValueError('폴백 Rclone 원본 경로는 최대 4096자까지 지정할 수 있습니다.')
        result = current_app.extensions['worker_jobs'].supply_source(job_id, **payload)
    except ConflictError as exc:
        return jsonify(error={'code': 'conflict', 'message': str(exc)}), 409
    except (ValueError, TypeError, AttributeError) as exc:
        return jsonify(error={'code': 'invalid_request', 'message': str(exc)}), 400
    if result is None:
        abort(404)
    current_app.extensions['worker_runner'].notify()
    return jsonify(result)


@api.get('/jobs')
def list_jobs():
    status = request.args.get('status') or None
    try:
        limit, offset = int(request.args.get('limit', 50)), int(request.args.get('offset', 0))
    except ValueError:
        return jsonify(error={'code': 'invalid_request', 'message': 'limit/offset은 정수여야 합니다.'}), 400
    if status not in (None, *STATUSES) or not 1 <= limit <= 200 or offset < 0:
        return jsonify(error={'code': 'invalid_request', 'message': '상태 또는 페이지 범위를 확인해주세요.'}), 400
    return jsonify(jobs=current_app.extensions['worker_jobs'].list(status, limit, offset), limit=limit, offset=offset)


@api.post('/jobs/<job_id>/cancel')
def cancel_job(job_id):
    try:
        job = current_app.extensions['worker_jobs'].cancel(job_id)
    except ValueError:
        return jsonify(error={'code': 'invalid_request', 'message': '작업 ID가 유효하지 않습니다.'}), 400
    if job is None:
        return jsonify(error={'code': 'not_found', 'message': '작업이 없으며 이후 등록도 차단했습니다.'}), 404, {'X-Worker-Cancel-Tombstone': '1'}
    current_app.extensions['worker_runner'].notify()
    return jsonify(job), 202 if job['status'] == 'running' else 200


@api.get('/events/state')
def event_state():
    return jsonify(current_app.extensions['worker_events'].state())


@api.get('/events')
def events():
    if request.method != 'GET':
        return jsonify(error={'code': 'method_not_allowed', 'message': 'GET만 사용할 수 있습니다.'}), 405
    raw = request.headers.get('Last-Event-ID')
    cursor = None
    if raw:
        if not re.fullmatch(r'[0-9]{1,19}', raw) or int(raw) > 2**63-1:
            return jsonify(error={'code': 'invalid_cursor', 'message': 'Last-Event-ID는 0 이상의 이벤트 번호여야 합니다.'}), 400
        cursor = int(raw)
    stream_id = request.args.get('stream_id')
    if stream_id is not None and not re.fullmatch(r'[a-f0-9]{32}', stream_id):
        return jsonify(error={'code': 'invalid_stream_id', 'message': 'stream_id가 유효하지 않습니다.'}), 400
    broker = current_app.extensions['worker_events']
    state = broker.state()
    try:
        lease = broker.acquire()
    except StreamLimitError:
        response = jsonify(error={'code': 'stream_limit', 'message': 'SSE 연결 상한 또는 서비스 종료 상태입니다.'})
        response.status_code = 429
        response.headers['Retry-After'] = '3'
        return response
    response = Response(broker.stream(lease, cursor, stream_id, state,
                        request.environ.get('waitress.client_disconnected')), mimetype='text/event-stream',
                        headers={'X-Accel-Buffering': 'no'})
    response.call_on_close(lease.release)
    return response
