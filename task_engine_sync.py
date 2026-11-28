# -*- coding: utf-8 -*-
import json
import threading
import time
import uuid

from sqlalchemy.exc import OperationalError

from .setup import F, P, db, logger
from .util_base import FeederUtil
from .task_cd2_completed_batch import CD2CompletedBatch


class EngineSyncJob:
    """엔진·DB 동기화 접수와 프로세스 간 진행 상태를 저장한다."""

    @staticmethod
    def _engine():
        return db.engines.get(P.package_name) or db.engine

    @staticmethod
    def _table():
        return f'{P.package_name}_engine_sync'

    @classmethod
    def _initialize(cls):
        with cls._engine().begin() as connection:
            connection.execute(db.text(f'''CREATE TABLE IF NOT EXISTS {cls._table()} (
                slot INTEGER PRIMARY KEY, job_id TEXT NOT NULL, state TEXT NOT NULL,
                request TEXT, payload TEXT NOT NULL)'''))

    @classmethod
    def status(cls, job_id=None):
        try:
            with cls._engine().connect() as connection:
                payload = connection.execute(db.text(f'SELECT payload FROM {cls._table()} WHERE slot=1')).scalar()
        except OperationalError as exc:
            # 최초 상태 조회는 테이블이 아직 없을 수 있다.
            if 'no such table:' not in str(exc):
                raise
            return None
        job = json.loads(payload) if payload else None
        if not job or (job_id and job['job_id'] != job_id):
            return None
        if job['state'] == 'running':
            pid, birth = job['process'].split(':')
            try:
                with open(f'/proc/{pid}/stat') as stream:
                    process = stream.read().rsplit(')', 1)[1].split()
                    alive = process[0] != 'Z' and process[19] == birth
            except FileNotFoundError:
                alive = False
            if not alive:
                job.update(state='failed', message='실행 프로세스 종료 · 마지막 진행 상태 보존', updated_at=time.time())
                if cls._save(job):
                    FeederUtil.release_runtime_lock('download_pipeline', 'engine-sync:' + job['job_id'])
        job.pop('process', None)
        return job

    @classmethod
    def _save(cls, job):
        with cls._engine().begin() as connection:
            return connection.execute(db.text(f'''UPDATE {cls._table()}
                SET state=:state, payload=:payload WHERE job_id=:id AND state='running' '''),
                dict(state=job['state'], payload=json.dumps(job, ensure_ascii=False), id=job['job_id'])).rowcount

    @classmethod
    def start(cls, engine_name, selected=None, confirm_delete=False):
        from .task_download import TaskDownloadBase
        cls._initialize()
        previous = cls.status()
        if previous and previous['state'] in ('queued', 'running'):
            return previous
        if selected is not None:
            control = FeederUtil.get_download_control_state()
            if not control['pause_requested'] or control['running']:
                raise ValueError('전체 작업이 완전히 중단된 뒤 연결할 수 있습니다. 중단 잠금은 유지됩니다.')

        job_id = uuid.uuid4().hex
        job = dict(job_id=job_id, mode='preview' if selected is None else 'apply',
                   engine_name=engine_name, state='queued', stage='queued',
                   current=0, total=None, updated_at=time.time())
        arguments = dict(selected=selected, confirm_delete=confirm_delete, engine_name=engine_name)
        with cls._engine().begin() as connection:
            accepted = connection.execute(db.text(f'''INSERT INTO {cls._table()}
                (slot, job_id, state, request, payload) VALUES (1, :id, 'queued', :request, :payload)
                ON CONFLICT(slot) DO UPDATE SET job_id=excluded.job_id, state=excluded.state,
                request=excluded.request, payload=excluded.payload
                WHERE state NOT IN ('queued', 'running')'''),
                dict(id=job_id, request=json.dumps(arguments), payload=json.dumps(job))).rowcount
        if not accepted:
            return cls.status()
        try:
            if F.config.get('use_celery', False):
                TaskDownloadBase.start.apply_async(args=('engine_sync', job_id), task_id=job_id)
            else:
                threading.Thread(target=cls.run, args=(job_id,), name='feeder-engine-sync', daemon=True).start()
        except Exception as exc:
            job.update(state='failed', message=str(exc), updated_at=time.time())
            with cls._engine().begin() as connection:
                connection.execute(db.text(f'''UPDATE {cls._table()} SET state='failed', request=NULL, payload=:payload
                    WHERE job_id=:id AND state='queued' '''), dict(payload=json.dumps(job), id=job_id))
            logger.exception('[엔진·DB 동기화] 비동기 접수 실패')
            return cls.status(job_id)
        return job

    @classmethod
    def run(cls, job_id):
        from .mod_download import ModuleDownload
        with F.app.app_context():
            with cls._engine().begin() as connection:
                row = connection.execute(db.text(f'''SELECT request, payload FROM {cls._table()}
                    WHERE job_id=:id AND state='queued' '''), dict(id=job_id)).first()
                if not row:
                    return
                job = json.loads(row.payload)
                job.update(state='running', process=CD2CompletedBatch._process_identity(), updated_at=time.time())
                claimed = connection.execute(db.text(f'''UPDATE {cls._table()} SET state='running', request=NULL, payload=:payload
                    WHERE job_id=:id AND state='queued' '''), dict(payload=json.dumps(job), id=job_id)).rowcount
            if not claimed:
                return
            last_update = float('-inf')

            def progress(stage, current, total, waiting=False, **details):
                nonlocal last_update
                now = time.monotonic()
                changed = (stage, waiting) != (job['stage'], job.get('waiting'))
                if changed or now - last_update >= 0.5 or (current == total and current != job['current']):
                    job.update(stage=stage, current=current, total=total, waiting=waiting,
                               updated_at=time.time(), details=details)
                    cls._save(job)
                    last_update = now

            try:
                result = ModuleDownload._ad_reabsorb(**json.loads(row.request), progress=progress, job_id=job_id)
                state = 'completed'
                if result['ret'] != 'success':
                    state = 'partial' if result.get('results') else 'failed'
                elif result.get('failed_count') or result.get('skip_count'):
                    state = 'partial'
                job.update(state=state, waiting=False, result=result, message=result.get('msg', ''))
            except Exception as exc:
                db.session.rollback()
                logger.exception('[엔진·DB 동기화] 작업 실패')
                job.update(state='failed', waiting=False, message=str(exc))
            finally:
                db.session.remove()
                job['updated_at'] = time.time()
                cls._save(job)
