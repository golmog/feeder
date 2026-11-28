# -*- coding: utf-8 -*-
"""User-requested, paused-pipeline CD2 history maintenance; no registration/upload stages."""
import json
import os
import threading
import time
import traceback
import uuid
from sqlalchemy import or_, and_, func
from .setup import F, P, db, logger
from .model_download import ModelDownload
from .util_base import FeederUtil
from .util_download import DownloadUtil
from .task_download import TaskDownload, TaskDownloadBase
from .util_block import DownloadBlock
from .util_download_activity import DownloadActivity



class CD2CompletedBatch:
    ACTIVE = ('queued', 'scanning', 'applying', 'cleaning')
    COUNTERS = ('page', 'pages', 'scanned', 'remote_completed', 'matched', 'applied',
                'already_completed', 'external', 'ambiguous', 'cleanup_accepted', 'held', 'errors',
                'processed_completed',
                'cleanup_processed', 'cleanup_total', 'cleanup_failed')

    @staticmethod
    def _log(job, message, level='info', activity=False):
        text = f"[CD2 Batch][{job['job_id']}] {str(message)}"
        getattr(logger, level)(text)
        if activity:
            DownloadActivity.record('CD2 완료 일괄 처리', text, level)

    @classmethod
    def _stage(cls, job, stage, message):
        job['stage'] = stage
        cls._log(job, message, activity=True)

    @staticmethod
    def _hold(job, reason, count=1):
        if job is not None:
            reasons = job.setdefault('hold_reason_counts', {})
            reasons[reason] = reasons.get(reason, 0) + count

    @classmethod
    def _error(cls, job, stage, exc, row=None):
        job['errors'] += 1
        detail = {'stage': stage, 'item_id': job.get('_item_id'),
                  'hash': str((row or {}).get('hash') or ''),
                  'kind': type(exc).__name__, 'message': str(exc)}
        details = job.setdefault('error_details', [])
        details.append(detail)
        del details[:-20]
        cls._hold(job, detail['message'])
        context = f"{stage} · 항목 {detail['item_id'] or '—'} · 해시 {detail['hash'] or '—'} · {detail['kind']}: {detail['message']}"
        cls._log(job, context, 'error', activity=len(details) <= 3)
        # traceback 원문을 그대로 기록한다.
        trace = traceback.format_exc()
        if trace.strip() != 'NoneType: None':
            logger.error(f"[CD2 Batch][{job['job_id']}] {trace}")

    @staticmethod
    def _engine():
        return db.engines.get(P.package_name) or db.engine

    @staticmethod
    def _table():
        return f'{P.package_name}_cd2_completed_batch'

    @classmethod
    def initialize(cls):
        with cls._engine().begin() as conn:
            conn.execute(db.text(f'''CREATE TABLE IF NOT EXISTS {cls._table()} (
                job_id VARCHAR(32) PRIMARY KEY, engine_name TEXT NOT NULL,
                created_at REAL NOT NULL, payload TEXT NOT NULL)'''))

    @classmethod
    def _save(cls, job):
        job['updated_at'] = time.time()
        with cls._engine().begin() as conn:
            conn.execute(db.text(f'UPDATE {cls._table()} SET payload=:payload WHERE job_id=:id'),
                         {'id': job['job_id'], 'payload': json.dumps(job)})

    @staticmethod
    def _process_identity():
        # /proc start time distinguishes PID reuse, including surviving Celery workers.
        with open(f'/proc/{os.getpid()}/stat') as stream:
            return f'{os.getpid()}:' + stream.read().rsplit(')', 1)[1].split()[19]

    @classmethod
    def _get(cls, engine_name=None, job_id=None):
        cls.initialize()
        field, value = ('job_id', job_id) if job_id else ('engine_name', engine_name)
        with cls._engine().connect() as conn:
            payload = conn.execute(db.text(f'SELECT payload FROM {cls._table()} WHERE {field}=:value '
                                          'ORDER BY created_at DESC LIMIT 1'), {'value': value}).scalar()
        job = json.loads(payload) if payload else None
        if job and job['state'] in cls.ACTIVE and job.get('process'):
            pid, birth = job['process'].split(':')
            try:
                with open(f'/proc/{int(pid)}/stat') as stream:
                    alive = stream.read().rsplit(')', 1)[1].split()[19] == birth
            except FileNotFoundError:
                alive = False
            if not alive:
                job.update(state='failed', finished_at=time.time(), reason='실행 프로세스 종료 · 부분 결과 보존, 재실행 가능')
                cls._log(job, job['reason'], 'error', activity=True)
                cls._save(job)
                FeederUtil.release_runtime_lock('download_pipeline', 'cd2-batch:' + job['job_id'])
        return job

    @classmethod
    def status(cls, engine_name):
        job = cls._get(engine_name=engine_name)
        if not job:
            return None
        # Never expose configuration, candidate metadata, source paths or credentials.
        return {key: value for key, value in job.items() if key not in ('process',)}

    @classmethod
    def start(cls, engine_name):
        configs = [c for c in FeederUtil.get_downloaders() if c.get('name') == engine_name]
        if len(configs) != 1 or configs[0].get('engine_type') != 'cd2':
            raise ValueError('저장된 CD2 엔진만 실행할 수 있습니다.')
        previous = cls._get(engine_name=engine_name)
        if previous and previous['state'] in cls.ACTIVE:
            return cls.status(engine_name)
        control = FeederUtil.get_download_control_state()
        if not control['pause_requested'] or control['running']:
            raise ValueError('다운로드 파이프라인을 완전히 중단한 후 실행하세요.')
        job_id = uuid.uuid4().hex
        owner = 'cd2-batch:' + job_id
        FeederUtil.init_runtime_locks()
        # Global serialization is intentionally stronger than per-path serialization.
        if not FeederUtil.acquire_runtime_lock('download_pipeline', owner, stale_after=None):
            previous = cls._get(engine_name=engine_name)
            if previous and previous['state'] in cls.ACTIVE:
                return cls.status(engine_name)
            raise ValueError('파이프라인/개별 실행/다른 일괄 작업이 실행 중입니다.')
        job = dict.fromkeys(cls.COUNTERS, 0)
        job.update(job_id=job_id, engine=engine_name, state='queued', stage='queued', reason='',
                   created_at=time.time(), error_details=[], hold_reason_counts={})
        if not F.config.get('use_celery', False):
            job['process'] = cls._process_identity()
        try:
            with cls._engine().begin() as conn:
                conn.execute(db.text(f'INSERT INTO {cls._table()} (job_id,engine_name,created_at,payload) '
                                     'VALUES (:id,:engine,:now,:payload)'),
                             dict(id=job_id, engine=engine_name, now=time.time(), payload=json.dumps(job)))
            cls._log(job, '일괄 처리 접수 · 실행 대기', activity=True)
            if F.config.get('use_celery', False):
                TaskDownloadBase.start.apply_async(args=('cd2_completed_batch', job_id), task_id=job_id)
            else:
                threading.Thread(target=cls.run, args=(job_id,), name='feeder-cd2-history', daemon=True).start()
        except Exception as exc:
            cls._error(job, '접수', exc)
            job.update(state='failed', finished_at=time.time(), reason='비동기 작업 접수 실패')
            cls._save(job)
            FeederUtil.release_runtime_lock('download_pipeline', owner)
            raise ValueError('비동기 작업을 접수하지 못했습니다.') from None
        return cls.status(engine_name)

    @classmethod
    def _scan(cls, engine, job):
        candidates, counts = [], {}
        for page, pages, rows in engine.iter_full_history():
            if not FeederUtil.is_download_paused():
                raise ValueError('사용자 중단 상태가 해제되어 종료')
            for row in rows:
                key = row.get('cd2_infohash') or ''
                counts[key] = counts.get(key, 0) + 1
                if row['statusCode'] == 2:
                    candidates.append(row)
            job.update(page=page, pages=pages, scanned=job['scanned'] + len(rows), remote_completed=len(candidates))
            cls._save(job)
            cls._log(job, f"전체 조회 · {page}/{pages}페이지 · {job['scanned']}건")
            FeederUtil.cooperate()
        cls._log(job, f"전체 조회 종료 · {job['scanned']}건", activity=True)
        return candidates, counts

    @staticmethod
    def _mapping(item, row, engine_name):
        task_id = str(row.get('task_id') or '').lower()
        if not task_id:
            return False
        if item.current_engine_name == engine_name and str(item.engine_task_id or '').lower() == task_id:
            return True
        if item.current_engine_name not in (None, '', engine_name):
            return False
        if item.engine_task_id and str(item.engine_task_id).lower() != task_id:
            return False
        state = item.upload_state or {}
        return any(source.get('engine_name') == engine_name and
                   str(source.get('task_id') or '').lower() == task_id
                   for source in (state.get('download_source') or {}, state.get('cd2_remote_completed') or {}))

    @classmethod
    def _owners(cls, row, engine_name):
        task_id = str(row.get('task_id') or '').lower()
        if task_id:
            rows = db.session.query(ModelDownload).filter(or_(
                and_(ModelDownload.current_engine_name == engine_name,
                     func.lower(ModelDownload.engine_task_id) == task_id),
                and_(ModelDownload.upload_state['download_source']['engine_name'].as_string() == engine_name,
                     func.lower(ModelDownload.upload_state['download_source']['task_id'].as_string()) == task_id),
                and_(ModelDownload.upload_state['cd2_remote_completed']['engine_name'].as_string() == engine_name,
                     func.lower(ModelDownload.upload_state['cd2_remote_completed']['task_id'].as_string()) == task_id))).all()
            rows = [item for item in rows if cls._mapping(item, row, engine_name)]
            if rows:
                return rows
        # 해시만 같은 과거 완료 행은 보고용으로만 연결한다. 다른 엔진 작업은 선점하지 않는다.
        if row.get('hash'):
            rows = db.session.query(ModelDownload).filter(ModelDownload.status == 'completed',
                func.lower(ModelDownload.infohash) == row['hash']).all()
            if len(rows) == 1:
                return rows
        return []

    @classmethod
    def _apply(cls, row, engine, config, job, refreshed_paths):
        owners = cls._owners(row, config['name'])
        if not owners:
            job['external'] += 1
            return True
        if len(owners) != 1:
            job['ambiguous'] += 1
            cls._hold(job, '연계 DB 작업 중복 · 상태 변경 생략')
            return False
        item = owners[0]
        job['_item_id'] = item.id
        job['matched'] += 1
        if item.status == 'completed':
            job['already_completed'] += 1
            return True
        # 후속 처리/사용자 확정 상태는 보존하고, 완료 히스토리만 정리한다.
        if item.status not in ('downloading', 'pending'):
            return True
        if DownloadBlock.stopped(item.id) or FeederUtil.transfer_destination_locked(item):
            job['held'] += 1
            cls._hold(job, '사용자 중단/진행 중 전송 상태 보존')
            return False
        item.current_engine_name = config['name']
        item.engine_task_id = row['task_id']
        TaskDownload._refresh_cd2_completed(engine, config, [(item, row)], refreshed_paths)
        if TaskDownload._handoff_remote_completed(item, engine, config, row, handoff_only=True):
            job['applied'] += 1
            return True
        else:
            job['held'] += 1
            cls._hold(job, item.error_message or '후속 인계 보류')
            return False

    @classmethod
    def run(cls, job_id):
        with F.app.app_context():
            job = cls._get(job_id=job_id)
            if not job or job['state'] != 'queued':
                return
            # Claim queued work atomically, so duplicate deliveries cannot release a live owner's lock.
            previous_payload = json.dumps(job)
            job.update(state='scanning', process=cls._process_identity())
            with cls._engine().begin() as conn:
                claimed = conn.execute(db.text(f'UPDATE {cls._table()} SET payload=:new WHERE job_id=:id AND payload=:old'),
                    {'new': json.dumps(job), 'id': job_id, 'old': previous_payload}).rowcount == 1
            if not claimed:
                return
            for key in cls.COUNTERS:
                job.setdefault(key, 0)
            job.setdefault('error_details', [])
            job.setdefault('hold_reason_counts', {})
            owner = 'cd2-batch:' + job_id
            acquired = False
            try:
                with cls._engine().connect() as conn:
                    actual = conn.execute(db.text(f'SELECT owner FROM {P.package_name}_runtime_lock '
                                                  "WHERE lock_name='download_pipeline'")).scalar()
                if actual != owner:
                    raise ValueError('실행 잠금 소유권 불일치')
                acquired = TaskDownload._run_mutex.acquire(blocking=False)
                if not acquired or not FeederUtil.is_download_paused():
                    raise ValueError('다른 실행 중이거나 사용자 중단 상태가 아님')
                configs = [c for c in FeederUtil.get_downloaders() if c.get('name') == job['engine'] and c.get('engine_type') == 'cd2']
                if len(configs) != 1:
                    raise ValueError('저장된 CD2 엔진 설정을 확인할 수 없음')
                config = configs[0]
                engine = DownloadUtil.create_engine(config)
                cls._stage(job, '전체 조회', '전체 조회 시작 · 1회 순회')
                cls._save(job)
                candidates, counts = cls._scan(engine, job)
                job['scan_done'] = True
                job['state'] = 'applying'
                cls._stage(job, 'DB 연계/상태 인계', f"DB 연계/상태 인계 시작 · 0/{len(candidates)}건")
                cls._save(job)
                delete_ids, refreshed_paths = set(), set()
                for row in candidates:
                    if not FeederUtil.is_download_paused():
                        raise ValueError('사용자 중단 상태가 해제되어 종료')
                    try:
                        cleanup_ready = cls._apply(row, engine, config, job, refreshed_paths)
                        db.session.commit()
                        if cleanup_ready:
                            key = row.get('cd2_infohash') or ''
                            if key and counts[key] == 1:
                                delete_ids.add(key)
                            else:
                                job['ambiguous'] += 1
                                cls._hold(job, '삭제 식별자 누락/중복')
                    except Exception as exc:
                        db.session.rollback()
                        cls._error(job, 'DB 연계/상태 인계', exc, row)
                    finally:
                        db.session.remove()
                        job.pop('_item_id', None)
                        job['processed_completed'] += 1
                    if job['processed_completed'] % 50 == 0 or job['processed_completed'] == len(candidates):
                        cls._log(job, f"DB 연계/상태 인계 · {job['processed_completed']}/{len(candidates)}건")
                    cls._save(job)
                    FeederUtil.cooperate()
                job['apply_done'] = True
                job['state'] = 'cleaning'
                job['cleanup_total'] = len(delete_ids)
                cls._stage(job, '히스토리 정리', f"히스토리 삭제 요청 · {len(delete_ids)}건 · 파일 보존" if delete_ids else '삭제 대상 없음')
                cls._save(job)
                if delete_ids:
                    if not FeederUtil.is_download_paused():
                        raise ValueError('사용자 중단 상태가 해제되어 종료')
                    try:
                        if not engine.delete_tasks(sorted(delete_ids), delete_files=False):
                            raise RuntimeError('히스토리 삭제 RPC 실패 · 개별 처리 여부 미확인')
                        job['cleanup_accepted'] = len(delete_ids)
                    except Exception as exc:
                        job['cleanup_failed'] = len(delete_ids)
                        cls._error(job, '히스토리 정리', exc)
                    finally:
                        job['cleanup_processed'] = len(delete_ids)
                job['cleanup_done'] = True
                job['state'] = 'partial' if any(job[key] for key in ('errors', 'held', 'ambiguous')) else 'completed'
                job['reason'] = '실행 종료 · 삭제 요청 수락은 원격 이력 소멸 확인이 아닙니다. 후속 상태는 큐에서 확인하세요.'
            except Exception as exc:
                db.session.rollback()
                job['failure_stage'] = job.get('stage', job['state'])
                job['error_kind'] = type(exc).__name__
                cls._error(job, job['failure_stage'], exc)
                job.update(state='partial' if job['scanned'] else 'failed',
                           reason='조회/RPC/실행 조건 오류 · 마지막 정상 페이지와 반영 결과 보존, 이력 정리 중단')
            finally:
                try:
                    job['finished_at'] = time.time()
                    cls._log(job, f"{job['state']} · 처리 {job['processed_completed']}/{job['remote_completed']}건 · "
                             f"삭제 요청 수락 {job['cleanup_accepted']}건 · 요청 실패 {job['cleanup_failed']}건 · 보류 {job['held']}건 · 오류 {job['errors']}건", activity=True)
                    cls._save(job)
                finally:
                    try:
                        FeederUtil.release_runtime_lock('download_pipeline', owner)
                    finally:
                        if acquired:
                            TaskDownload._run_mutex.release()
                        db.session.remove()
