"""경로 검증과 트랜잭션 기반의 영속 작업 큐."""

from contextlib import closing
from datetime import datetime, timezone
import math
import re
import json
from rclone_logging import (HTTP_FALLBACK_MESSAGES, classify_error, classify_auth_error,
                            remote_path, validate_extra_args, validate_files)


STATUSES = ('queued', 'running', 'completed', 'failed', 'cancelled')


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='microseconds')


class ConflictError(ValueError):
    pass


def validate_payload(payload, settings) -> dict:
    if not isinstance(payload, dict) or set(payload) - {'job_id', 'source', 'destination', 'config_version', 'exclude_patterns', 'drive_impersonate', 'rclone_transfers', 'rclone_extra_args', 'session_id', 'source_kind', 'source_files'}:
        raise ValueError('작업 경로·설정 버전·필터·위임·전송 수·추가 옵션의 지원 필드만 지정할 수 있습니다.')
    job_id = payload.get('job_id')
    session_id = payload.get('session_id')
    if not isinstance(session_id, str) or not re.fullmatch(r'[a-f0-9]{32}', session_id):
        raise ValueError('현재 Feeder 실행의 session_id가 필요합니다.')
    if not isinstance(job_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', job_id):
        raise ValueError('job_id는 영문·숫자로 시작하는 1~128자의 영문·숫자·점·밑줄·하이픈이어야 합니다.')
    remotes = settings.validate_remotes()
    source_kind = payload.get('source_kind', 'remote')
    if source_kind not in ('remote', 'url_files'):
        raise ValueError('지원하지 않는 소스 종류입니다.')
    for field, allowed in remotes.items():
        value = payload.get(field)
        if not isinstance(value, str) or not 1 <= len(value) <= 4096 or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise ValueError(f'{field}의 경로가 유효하지 않습니다.')
        if field == 'source' and source_kind == 'url_files':
            if not (value.startswith('cd2:/') or re.fullmatch(r'direct-url:[A-Za-z0-9_.%/-]+', value)):
                raise ValueError('URL 파일 소스에는 URL이 없는 엔진 논리 식별자가 필요합니다.')
            continue
        name, decoded = remote_path(value)
        if name not in allowed:
            raise ValueError(f'{field}에는 워커 Rclone 설정에 정의된 지원 타입의 리모트 경로를 지정해주세요.')
        if field == 'destination' and re.fullmatch(r'\{[^}]+\}/?', decoded):
            raise ValueError('목적지에는 드라이브 루트 아래의 작업 폴더를 지정해주세요.')
    version = payload.get('config_version', 1)
    if type(version) is not int or version < 1:
        raise ValueError('config_version은 양의 정수여야 합니다.')
    result = {**{key: payload[key] for key in ('job_id', 'source', 'destination')}, 'config_version': version}
    result['source_kind'] = source_kind
    if payload.get('source_files'):
        raise ValueError('URL은 대기열 등록이 아니라 작업 시작 후 source API로 전달해주세요.')
    result['session_id'] = session_id
    if 'rclone_extra_args' not in payload:
        raise ValueError('rclone_extra_args 배열이 필요합니다. 추가 옵션이 없으면 빈 배열을 지정해주세요.')
    result['rclone_extra_args'] = validate_extra_args(payload['rclone_extra_args'])
    if 'rclone_transfers' in payload:
        transfers = payload['rclone_transfers']
        if type(transfers) is not int or not 1 <= transfers <= 2**31 - 1:
            raise ValueError('rclone_transfers에는 1 이상의 정수를 지정해주세요.')
        result['rclone_transfers'] = transfers
    if 'drive_impersonate' in payload:
        email = payload['drive_impersonate']
        if (not isinstance(email, str) or len(email) > 254 or
                (email and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._%+-]{0,63}@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?', email))):
            raise ValueError('drive_impersonate에는 위임할 계정 이메일을 지정해주세요.')
        result['drive_impersonate'] = email
    if 'exclude_patterns' in payload:
        patterns = payload['exclude_patterns']
        if (not isinstance(patterns, list) or len(patterns) > 128 or
                any(not isinstance(value, str) or not 1 <= len(value) <= 512 or
                    any(ord(char) < 32 or ord(char) == 127 or 0xD800 <= ord(char) <= 0xDFFF for char in value)
                    for value in patterns) or sum(len(value) for value in patterns) > 16384):
            raise ValueError('전송 제외 패턴은 128개·개별 512자·총 16384자 이내의 문자열 목록이어야 합니다.')
        result['exclude_patterns'] = list(patterns)
    return result


def as_dict(row) -> dict:
    job = {field: row[field] for field in ('job_id', 'status', 'source', 'destination', 'created_at',
        'started_at', 'finished_at', 'bytes_transferred', 'total_bytes', 'speed', 'eta', 'error_message',
        'rclone_exit_code', 'config_version', 'cancel_requested', 'exclude_patterns', 'drive_impersonate',
        'rclone_transfers', 'rclone_extra_args', 'chargeable_bytes', 'error_type', 'session_id',
        'source_kind', 'rclone_fallback_status')}
    if job.get('rclone_extra_args') is None:
        job.pop('rclone_extra_args', None)
    else:
        job['rclone_extra_args'] = json.loads(job['rclone_extra_args'])
    if job.get('rclone_transfers') is None:
        job.pop('rclone_transfers', None)
    job['cancel_requested'] = bool(job['cancel_requested'])
    source = json.loads(row['source_files'])
    job['source_required'] = bool(job['status'] == 'running' and not job['cancel_requested'] and
        job['source_kind'] == 'url_files' and isinstance(source, dict) and source.get('required'))
    if job['source_required']:
        job['source_relative_paths'] = source.get('relative_paths')
        if source.get('rclone_fallback'):
            job['source_rclone_fallback'] = True
    job['exclude_patterns'] = json.loads(job['exclude_patterns'])
    total = job['total_bytes']
    job['progress'] = {
        'bytes_transferred': job['bytes_transferred'], 'total_bytes': total,
        'percent': min(100.0, 100 * job['bytes_transferred'] / total) if total else (100.0 if job['status'] == 'completed' else 0.0),
        'speed_bytes_per_sec': job['speed'], 'eta_seconds': job['eta'],
    }
    auth = classify_auth_error(job.get('error_message'), job['source'], job['destination']) if job['status'] == 'failed' else None
    # 서명 URL 만료는 CD2 엔진의 계정 인증 실패가 아니다. 다음 제출에서 URL을 재발급한다.
    if (auth and job['source_kind'] == 'url_files' and job['rclone_fallback_status'] != 'failed' and
            auth['origin'] == 'source'):
        auth = None
    job['error_origin'] = auth['origin'] if auth else None
    job['error_code'] = auth['code'] if auth else None
    return job


class JobStore:
    def __init__(self, database, events):
        self.database = database
        self.events = events

    def commit(self, connection):
        connection.commit()
        self.events.notify()

    def event(self, connection, job_id, event_type):
        row = connection.execute('SELECT * FROM jobs WHERE job_id=?', (job_id,)).fetchone()
        if row is not None:
            job = as_dict(row)
            payload = {key: job[key] for key in ('job_id', 'status', 'progress', 'cancel_requested',
                'created_at', 'started_at', 'finished_at', 'error_message', 'rclone_exit_code', 'config_version',
                'chargeable_bytes', 'error_type', 'rclone_fallback_status')}
            payload.update(error_origin=job['error_origin'], error_code=job['error_code'])
            self.events.append(connection, event_type, payload)

    def worker_status(self, running, failure=False):
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            counts = {r['status']: r['count'] for r in connection.execute(
                "SELECT status,count(*) AS count FROM jobs WHERE status IN ('running','queued') GROUP BY status")}
            self.events.append(connection, 'worker.status', {'running': running, 'failure': failure,
                'active_jobs': counts.get('running', 0), 'queued_jobs': counts.get('queued', 0)})
            self.commit(connection)

    @staticmethod
    def log(connection, job_id, message):
        connection.execute('INSERT INTO job_logs(job_id,timestamp,message) VALUES (?,?,?)', (job_id, now(), message))
        connection.execute('DELETE FROM job_logs WHERE job_id=? AND id NOT IN (SELECT id FROM job_logs WHERE job_id=? ORDER BY id DESC LIMIT 50)', (job_id, job_id))

    def submit(self, data):
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            try:
                session = connection.execute("SELECT value FROM schema_meta WHERE key='feeder_session_id'").fetchone()
                if not session or not data.get('session_id') or data['session_id'] != session['value']:
                    raise ConflictError('Feeder 세션 초기화 확인 후 현재 세션으로 등록해주세요.')
                if not data['job_id'].startswith(data['session_id'] + '-'):
                    raise ConflictError('새 작업 ID는 현재 Feeder 세션 ID와 하이픈으로 시작해야 합니다.')
                row = connection.execute('SELECT * FROM jobs WHERE job_id=?', (data['job_id'],)).fetchone()
                if row:
                    if row['source_kind'] != data.get('source_kind', 'remote'):
                        raise ConflictError('동일 job_id의 소스 종류 또는 파일 목록이 다릅니다.')
                    if any(row[key] != data[key] for key in ('source', 'destination', 'config_version')):
                        raise ConflictError('동일 job_id에 다른 작업 내용이 등록되어 있습니다.')
                    if json.loads(row['exclude_patterns']) != data.get('exclude_patterns', []):
                        raise ConflictError('동일 job_id의 전송 제외 패턴이 다릅니다.')
                    if row['drive_impersonate'] != data.get('drive_impersonate', ''):
                        raise ConflictError('동일 job_id의 위임 계정이 다릅니다.')
                    if row['rclone_transfers'] != data.get('rclone_transfers'):
                        raise ConflictError('동일 job_id의 파일 동시 전송 수가 다릅니다.')
                    stored_args = json.loads(row['rclone_extra_args']) if row['rclone_extra_args'] is not None else None
                    if stored_args != data.get('rclone_extra_args'):
                        raise ConflictError('동일 job_id의 Rclone 추가 옵션이 다릅니다.')
                    return as_dict(row)
                if connection.execute('SELECT 1 FROM cancelled_job_ids WHERE job_id=?', (data['job_id'],)).fetchone():
                    raise ConflictError('등록 전에 취소된 작업 ID입니다.')
                from .configuration import Configurations
                if data['config_version'] != Configurations.read(connection)['config_version']:
                    raise ValueError('작업은 현재 활성 설정 버전으로 등록해야 합니다.')
                connection.execute('INSERT INTO jobs(job_id,status,source,destination,created_at,config_version) VALUES (?,\'queued\',?,?,?,?)',
                                   (data['job_id'], data['source'], data['destination'], now(), data['config_version']))
                connection.execute('UPDATE jobs SET exclude_patterns=? WHERE job_id=?',
                    (json.dumps(data.get('exclude_patterns', [])), data['job_id']))
                connection.execute('UPDATE jobs SET drive_impersonate=? WHERE job_id=?',
                    (data.get('drive_impersonate', ''), data['job_id']))
                connection.execute('UPDATE jobs SET rclone_transfers=? WHERE job_id=?',
                    (data.get('rclone_transfers'), data['job_id']))
                connection.execute('UPDATE jobs SET rclone_extra_args=? WHERE job_id=?',
                    (json.dumps(data['rclone_extra_args'], ensure_ascii=False), data['job_id']))
                connection.execute('UPDATE jobs SET session_id=? WHERE job_id=?', (data['session_id'], data['job_id']))
                connection.execute('UPDATE jobs SET source_kind=?,source_files=? WHERE job_id=?',
                    (data.get('source_kind', 'remote'), json.dumps(data.get('source_files', []), ensure_ascii=False), data['job_id']))
                self.log(connection, data['job_id'], '작업 등록')
                self.event(connection, data['job_id'], 'job.queued')
                self.commit(connection)
            except Exception:
                connection.rollback()
                raise
        return self.get(data['job_id'])

    def reset_session(self, session_id):
        """이전 실행이 모두 종료된 경우에만 작업 기록을 원자적으로 초기화한다."""
        if not isinstance(session_id, str) or not re.fullmatch(r'[a-f0-9]{32}', session_id):
            raise ValueError('Feeder 세션 ID가 유효하지 않습니다.')
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            try:
                current = connection.execute("SELECT value FROM schema_meta WHERE key='feeder_session_id'").fetchone()
                if current and current['value'] == session_id:
                    return {'session_id': session_id, 'reset': False}
                if connection.execute("SELECT 1 FROM jobs WHERE status IN ('queued','running') LIMIT 1").fetchone():
                    raise ConflictError('이전 워커 작업의 종료 확인을 기다립니다.')
                connection.execute('DELETE FROM job_logs')
                connection.execute('DELETE FROM jobs')
                connection.execute('DELETE FROM cancelled_job_ids')
                connection.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES ('feeder_session_id',?)", (session_id,))
                self.commit(connection)
            except Exception:
                connection.rollback()
                raise
        return {'session_id': session_id, 'reset': True}

    def acknowledge(self, job_id, session_id):
        """Feeder가 영속 확정한 종료 작업만 지우고 같은 ID의 재접수를 막는다."""
        if (not isinstance(session_id, str) or not re.fullmatch(r'[a-f0-9]{32}', session_id) or
                not isinstance(job_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', job_id)):
            raise ValueError('작업 ID와 세션 ID가 유효하지 않습니다.')
        if not job_id.startswith(session_id + '-'):
            raise ConflictError('작업 ID의 소유 세션이 일치하지 않습니다.')
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            try:
                row = connection.execute('SELECT status,session_id FROM jobs WHERE job_id=?', (job_id,)).fetchone()
                if row is None:
                    if connection.execute('SELECT 1 FROM cancelled_job_ids WHERE job_id=?', (job_id,)).fetchone():
                        return {'job_id': job_id, 'removed': False, 'already_absent': True}
                    return None
                if row['session_id'] != session_id:
                    raise ConflictError('작업의 소유 세션이 일치하지 않습니다.')
                if row['status'] not in ('completed', 'failed', 'cancelled'):
                    raise ConflictError('실행·대기 작업의 결과는 승인할 수 없습니다.')
                connection.execute('INSERT OR IGNORE INTO cancelled_job_ids(job_id,created_at) VALUES (?,?)', (job_id, now()))
                connection.execute('DELETE FROM job_logs WHERE job_id=?', (job_id,))
                connection.execute('DELETE FROM jobs WHERE job_id=?', (job_id,))
                self.commit(connection)
            except Exception:
                connection.rollback()
                raise
        return {'job_id': job_id, 'removed': True, 'already_absent': False}

    def get(self, job_id):
        with closing(self.database.connect()) as connection:
            row = connection.execute('SELECT * FROM jobs WHERE job_id=?', (job_id,)).fetchone()
        return as_dict(row) if row else None

    def is_tombstoned(self, job_id):
        """재접수 방지 기록의 존재만 확인하며 완료나 ACK 여부를 추론하지 않는다."""
        with closing(self.database.connect()) as connection:
            return connection.execute('SELECT 1 FROM cancelled_job_ids WHERE job_id=?', (job_id,)).fetchone() is not None

    def list(self, status, limit, offset):
        with closing(self.database.connect()) as connection:
            where = ' WHERE status=?' if status else ''
            params = [status] if status else []
            rows = connection.execute('SELECT * FROM jobs' + where + ' ORDER BY created_at DESC,rowid DESC LIMIT ? OFFSET ?', params + [limit, offset]).fetchall()
        return [as_dict(row) for row in rows]

    def cancel(self, job_id):
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', job_id):
            raise ValueError('작업 ID가 유효하지 않습니다.')
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            row = connection.execute('SELECT status,cancel_requested FROM jobs WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                connection.execute('INSERT OR IGNORE INTO cancelled_job_ids(job_id,created_at) VALUES (?,?)', (job_id, now()))
                self.commit(connection)
                return None
            if row['status'] == 'queued':
                connection.execute("UPDATE jobs SET status='cancelled',cancel_requested=1,finished_at=?,speed=0,eta=NULL,chargeable_bytes=0 WHERE job_id=?", (now(), job_id))
                self.log(connection, job_id, '대기 작업 취소')
                self.event(connection, job_id, 'job.cancelled')
            elif row['status'] == 'running' and not row['cancel_requested']:
                connection.execute('UPDATE jobs SET cancel_requested=1 WHERE job_id=?', (job_id,))
                self.log(connection, job_id, '실행 작업 취소 요청')
                self.event(connection, job_id, 'job.progress')
            self.commit(connection)
        return self.get(job_id)

    def recover(self):
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            rows = connection.execute("SELECT job_id,cancel_requested FROM jobs WHERE status='running'").fetchall()
            for row in rows:
                connection.execute("UPDATE jobs SET status=?,finished_at=?,speed=0,eta=NULL,error_message=?,error_type='UNKNOWN_ERROR',source_files='[]' WHERE job_id=?",
                    ('cancelled' if row['cancel_requested'] else 'failed', now(), '워커가 재시작되어 이전 전송이 중단됐습니다.', row['job_id']))
                self.log(connection, row['job_id'], '재시작 중단 복구')
                self.event(connection, row['job_id'], 'job.cancelled' if row['cancel_requested'] else 'job.failed')
            self.commit(connection)

    def claim(self, respect_limit=True):
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            row = connection.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY created_at,rowid LIMIT 1").fetchone()
            if row is None:
                return None
            connection.execute("UPDATE jobs SET status='running',started_at=?,source_files=? WHERE job_id=? AND status='queued'",
                (now(), json.dumps({'required': True, 'relative_paths': None}) if row['source_kind'] == 'url_files' else '[]', row['job_id']))
            self.log(connection, row['job_id'], '전송 시작')
            self.event(connection, row['job_id'], 'job.started')
            self.commit(connection)
        job = self.get(row['job_id'])
        return job

    def request_source(self, job_id, relative_paths, rclone_fallback=False):
        request = {'required': True, 'relative_paths': relative_paths}
        if rclone_fallback:
            request['rclone_fallback'] = True
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            connection.execute("UPDATE jobs SET source_files=? WHERE job_id=? AND status='running' AND cancel_requested=0",
                (json.dumps(request), job_id))
            self.event(connection, job_id, 'job.progress')
            self.commit(connection)

    def supply_source(self, job_id, session_id, source_files=None, error_message=None,
                      allow_rclone_fallback=False, fallback_source=None):
        files = validate_files(source_files) if source_files is not None else None
        if error_message is not None and (not isinstance(error_message, str) or not error_message):
            raise ValueError('소스 발급 오류 내용이 필요합니다.')
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            row = connection.execute('SELECT * FROM jobs WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                return None
            request = json.loads(row['source_files'])
            if (row['session_id'] != session_id or row['status'] != 'running' or row['cancel_requested'] or
                    row['source_kind'] != 'url_files' or not isinstance(request, dict) or not request.get('required')):
                raise ConflictError('현재 세션의 실행 중 소스 요청에만 응답할 수 있습니다.')
            paths = request.get('relative_paths')
            if files is not None and paths is not None and {f['relative_path'] for f in files} != set(paths):
                raise ValueError('요청한 만료 파일만 전달해주세요.')
            if request.get('rclone_fallback'):
                if files is not None or error_message is not None:
                    raise ValueError('요청한 폴백 Rclone 원본 경로만 전달해주세요.')
                if fallback_source is not None:
                    try:
                        remote_path(fallback_source)
                    except ValueError:
                        fallback_source = None
                response = {'fallback_source': fallback_source}
            elif files is None and error_message is None:
                raise ValueError('요청한 URL 파일 또는 발급 오류가 필요합니다.')
            elif error_message is not None and not allow_rclone_fallback:
                message = str(error_message)
                connection.execute("UPDATE jobs SET status='failed',finished_at=?,error_message=?,error_type=?,source_files='{}' WHERE job_id=?",
                    (now(), message, classify_error(message), job_id))
                self.log(connection, job_id, message)
                self.event(connection, job_id, 'job.failed')
                response = None
            else:
                response = ({'files': files, 'error': error_message} if allow_rclone_fallback else files)
            if response is not None:
                connection.execute('UPDATE jobs SET source_files=? WHERE job_id=?',
                    (json.dumps(response, ensure_ascii=False), job_id))
            self.commit(connection)
        return self.get(job_id)

    def take_source(self, job_id):
        """실행 스레드가 URL을 인수하면 DB에는 비밀 자료를 남기지 않는다."""
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            row = connection.execute('SELECT status,cancel_requested,source_files FROM jobs WHERE job_id=?', (job_id,)).fetchone()
            files = json.loads(row['source_files']) if row else None
            ready = isinstance(files, list) or (isinstance(files, dict) and not files.get('required'))
            if not row or row['status'] != 'running' or row['cancel_requested'] or not ready or not files:
                return None
            connection.execute("UPDATE jobs SET source_files='{}' WHERE job_id=?", (job_id,))
            connection.commit()
        return files

    def rclone_fallback(self, job_id, stage):
        previous = 'started' if stage in ('completed', 'failed') else None
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            changed = connection.execute(
                "UPDATE jobs SET rclone_fallback_status=? WHERE job_id=? AND status='running' AND cancel_requested=0 "
                "AND rclone_fallback_status IS ?", (stage, job_id, previous))
            if changed.rowcount:
                self.log(connection, job_id, HTTP_FALLBACK_MESSAGES[stage])
                self.event(connection, job_id, 'job.progress')
            self.commit(connection)
        return bool(changed.rowcount)

    def progress(self, job_id, stats):
        def number(key, integer=False):
            value = stats.get(key)
            if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
                return None
            if value > (2**63-1):
                return None
            return int(value) if integer else float(value)
        transferred, total, speed, eta = number('bytes', True), number('totalBytes', True), number('speed'), number('eta')
        with closing(self.database.connect()) as connection:
            changed = connection.execute("UPDATE jobs SET bytes_transferred=MAX(bytes_transferred,COALESCE(?,bytes_transferred)),total_bytes=COALESCE(?,total_bytes),speed=COALESCE(?,speed),eta=? WHERE job_id=? AND status='running'",
                               (transferred, total, speed, eta, job_id))
            if changed.rowcount:
                self.event(connection, job_id, 'job.progress')
            self.commit(connection)

    def finish(self, job_id, exit_code, error=None):
        with closing(self.database.connect()) as connection:
            connection.execute('BEGIN IMMEDIATE')
            row = connection.execute('SELECT status,cancel_requested FROM jobs WHERE job_id=?', (job_id,)).fetchone()
            if row is None or row['status'] != 'running':
                return
            status = 'cancelled' if row['cancel_requested'] else ('completed' if exit_code == 0 and error is None else 'failed')
            message = None if status in ('completed', 'cancelled') else (error or f'Rclone 종료 코드 {exit_code}')
            connection.execute("UPDATE jobs SET status=?,finished_at=?,speed=0,eta=NULL,rclone_exit_code=?,error_message=?,error_type=?,source_files='[]' WHERE job_id=?",
                               (status, now(), exit_code, message, classify_error(message) if message else None, job_id))
            self.log(connection, job_id, f'전송 종료: {status}')
            if message:
                self.log(connection, job_id, message)
            self.event(connection, job_id, 'job.'+status)
            self.commit(connection)

    def accounting(self, job_id, amount):
        """전송을 시작한 파일의 전체 크기를 저장하며 불확실하면 예약량을 유지한다."""
        with closing(self.database.connect()) as connection:
            connection.execute("UPDATE jobs SET chargeable_bytes=? WHERE job_id=? AND status='running'", (amount, job_id))
            connection.commit()
