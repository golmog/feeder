# -*- coding: utf-8 -*-
from datetime import datetime
import hashlib
import base64
from sqlalchemy import desc, or_, and_, case, func

from .setup import *
from .util_base import FeederUtil

PACKAGE_NAME = P.package_name


class ModelDownload(ModelBase):
    P = P
    __tablename__ = f'{PACKAGE_NAME}_download'
    __table_args__ = {'mysql_collate': 'utf8_general_ci'}
    __bind_key__ = PACKAGE_NAME

    id = db.Column(db.Integer, primary_key=True)
    created_time = db.Column(db.DateTime, default=datetime.now)
    updated_time = db.Column(db.DateTime, default=datetime.now, onupdate=datetime.now)
    completed_time = db.Column(db.DateTime, nullable=True, index=True)

    feed_name = db.Column(db.String, index=True)
    title = db.Column(db.String, index=True)
    magnet = db.Column(db.String, index=True)
    infohash = db.Column(db.String, index=True, nullable=True)
    file_name = db.Column(db.String, nullable=True, index=True)
    source_file_name = db.Column(db.String, nullable=True)
    video_manifest = db.Column(db.JSON, nullable=True)
    output_folder_name = db.Column(db.String, nullable=True, index=True)
    file_size = db.Column(db.BigInteger, default=0)

    status = db.Column(db.String, index=True, default='pending')

    priority_chain = db.Column(db.JSON)
    current_engine_index = db.Column(db.Integer, default=None)
    current_engine_name = db.Column(db.String, nullable=True)
    engine_task_id = db.Column(db.String, nullable=True)

    local_path = db.Column(db.String, nullable=True)
    destination_type = db.Column(db.String, default='local')
    gdrive_upload_path = db.Column(db.String, nullable=True)
    gdrive_complete_path = db.Column(db.String, nullable=True)
    gdrive_remote_id = db.Column(db.String, nullable=True)
    gdrive_account = db.Column(db.String, nullable=True)
    # 업로드 완료 이후 원격 이동/원본 정리 재시도에 필요한 단계와 경로
    upload_state = db.Column(db.JSON, nullable=True)

    engine_added_time = db.Column(db.DateTime, nullable=True)
    last_status_time = db.Column(db.DateTime, nullable=True)
    remote_missing_since = db.Column(db.DateTime, nullable=True)
    last_move_attempt_time = db.Column(db.DateTime, nullable=True)

    error_message = db.Column(db.Text, nullable=True)
    transfer_error_type = db.Column(db.String, nullable=True)
    source_unavailable_since = db.Column(db.DateTime, nullable=True)
    upload_retry_after = db.Column(db.DateTime, nullable=True)

    @staticmethod
    def is_blocked(infohash=None, magnet=None):
        return db.session.query(ModelDownloadBlock).filter_by(
            content_key=ModelDownloadBlock.key(infohash, magnet)).first() is not None

    def __init__(self, feed_name, title, magnet, infohash=None):
        self.created_time = datetime.now()
        self.updated_time = datetime.now()
        self.feed_name = feed_name
        self.title = title
        self.magnet = magnet
        self.infohash = infohash
        self.status = 'pending'
        self.priority_chain = []
        self.current_engine_index = None

    def as_dict(self):
        ret = {x.name: getattr(self, x.name) for x in self.__table__.columns}
        ret['download_action'] = self.download_action()
        ret['remote_submission'] = self.remote_submission()
        ret['duplicate_of'] = (self.video_manifest or {}).get('duplicate_of')
        ret['created_time'] = self.created_time.strftime('%Y-%m-%d %H:%M:%S') if self.created_time else ''
        ret['updated_time'] = self.updated_time.strftime('%Y-%m-%d %H:%M:%S') if self.updated_time else ''
        ret['completed_time'] = self.completed_time.strftime('%Y-%m-%d %H:%M:%S') if self.completed_time else ''
        ret['engine_added_time'] = self.engine_added_time.strftime('%Y-%m-%d %H:%M:%S') if self.engine_added_time else ''
        ret['last_status_time'] = self.last_status_time.strftime('%Y-%m-%d %H:%M:%S') if self.last_status_time else ''
        ret['remote_missing_since'] = self.remote_missing_since.strftime('%Y-%m-%d %H:%M:%S') if self.remote_missing_since else ''
        ret['last_move_attempt_time'] = self.last_move_attempt_time.strftime('%Y-%m-%d %H:%M:%S') if self.last_move_attempt_time else ''
        for key in ('source_unavailable_since', 'upload_retry_after'):
            value = getattr(self, key)
            ret[key] = value.strftime('%Y-%m-%d %H:%M:%S') if value else ''
        ret['successful'] = self.status == 'completed' or (self.status == 'move_failed' and self.completed_time is not None)
        return ret

    @classmethod
    def success_filter(cls):
        return or_(cls.status == 'completed', and_(cls.status == 'move_failed', cls.completed_time.isnot(None)))

    @classmethod
    def failure_filter(cls):
        return or_(cls.status == 'failed', and_(cls.status == 'move_failed', cls.completed_time.is_(None)))

    def download_action(self):
        """기록된 다운로드·전송 단계로 수동 버튼의 역할을 결정한다."""
        if self.status in ('completed', 'failed'):
            return 'redownload'
        if self.status == 'blocked':
            return ''
        if self.status == 'pending':
            wait = (self.upload_state or {}).get('registration_wait') or {}
            return 'initialize' if wait.get('uncertain') else ''
        if self.status in ('cancelled', 'move_failed') and self.completed_time is not None:
            return 'resume'
        state = self.upload_state or {}
        if (self.status in ('local_staging', 'relay_transferring', 'uploading') or
                any(state.get(key) for key in ('worker', 'phase', 'cleanup_pending', 'relay_claim_id', 'staging_local_path', 'incoming'))):
            return 'resume'
        status = (state.get('hold') or {}).get('resume_status') if self.status == 'upload_held' else self.status
        assigned = bool(self.current_engine_name or self.engine_task_id or
                        (state.get('download_source') or {}).get('engine_name') or
                        (state.get('registration_wait') or {}).get('engine'))
        if assigned and status in ('downloading', 'downloaded', 'waiting_transporter', 'pending_local_staging',
                                   'pending_upload', 'pending_relay', 'cancelled', 'move_failed'):
            return 'initialize'
        return ''

    def remote_submission(self):
        """원격 접수와 FF의 모니터링 상태를 구분할 공개 정보만 반환한다."""
        remote = (self.upload_state or {}).get('worker') or {}
        submission = remote.get('submission')
        return submission if remote.get('job_id') and not remote.get('settled') and submission in ('accepted', 'uncertain') else None

    def mark_video_stored(self):
        """실제 보관 완료 경로에서만 다음 작업의 중복 비교 근거로 확정한다."""
        if self.video_manifest and not self.video_manifest.get('duplicate_of'):
            self.video_manifest = dict(self.video_manifest, stored=True)

    @classmethod
    def get_by_magnet(cls, magnet: str):
        try:
            return db.session.query(cls).filter_by(magnet=magnet).first()
        except Exception as e:
            logger.error(f"ModelDownload.get_by_magnet 오류: {e}")
            return None

    @classmethod
    def get_by_infohash(cls, infohash: str):
        if not infohash:
            return None
        try:
            return db.session.query(cls).filter_by(infohash=infohash.lower()).first()
        except Exception as e:
            logger.error(f"ModelDownload.get_by_infohash 오류: {e}")
            return None

    @classmethod
    def get_list_by_status(cls, statuses: list[str], limit: int = None):
        try:
            query = db.session.query(cls).filter(cls.status.in_(statuses)).order_by(cls.id.asc())
            if limit and limit > 0:
                query = query.limit(limit)
            return query.all()
        except Exception as e:
            logger.error(f"ModelDownload.get_list_by_status 오류: {e}")
            return []

    @classmethod
    def list_filter_options(cls):
        """설정에서 사라진 이름도 포함해 전체 이력의 필터 값을 조회한다."""
        try:
            result = {'success': True}
            for name, column in (('feed_select', cls.feed_name), ('engine_select', cls.current_engine_name)):
                result[name] = [row[0] for row in db.session.query(column).filter(
                    column.isnot(None), func.trim(column) != '').distinct().order_by(column.asc()).all()]
            return result
        except Exception:
            logger.error('[ModelDownload] 다운로드 필터 옵션 조회 실패')
            return {'success': False}
        finally:
            db.session.remove()

    @classmethod
    def web_list(cls, req):
        try:
            try:
                raw_page = req.form.get('page')
                page = int(raw_page) if (raw_page and str(raw_page).isdigit() and int(raw_page) > 0) else 1
            except Exception:
                page = 1

            try:
                raw_size = req.form.get('page_size')
                page_size = int(raw_size) if (raw_size and str(raw_size).isdigit() and int(raw_size) > 0) else 25
            except Exception:
                page_size = 25

            status_filter = req.form.get('status_filter', 'all')
            search_word = req.form.get('search_word', '').strip()
            search_scope = req.form.get('download_search_scope', 'all')
            if search_scope not in ('all', 'id', 'title', 'file_name', 'link'):
                search_scope = 'all'

            query = db.session.query(cls)
            for name, column in (('feed_select', cls.feed_name), ('engine_select', cls.current_engine_name)):
                value = req.form.get(name, 'all')
                if value and value != 'all':
                    query = query.filter(column == value)

            if status_filter != 'all':
                if status_filter == 'completed':
                    # 정상 완료와 중복 생략은 동일한 completed 중 duplicate_of로 구분한다.
                    query = query.filter(cls.status == 'completed', cls.video_manifest['duplicate_of'].as_integer().is_(None))
                elif status_filter == 'duplicate':
                    query = query.filter(cls.status == 'completed', cls.video_manifest['duplicate_of'].as_integer().isnot(None))
                elif status_filter == 'failed':
                    query = query.filter(cls.failure_filter())
                elif status_filter == 'active':
                    query = query.filter(cls.status.in_([
                        'pending', 'downloading', 'pending_local_staging',
                        'local_staging', 'downloaded', 'waiting_transporter', 'pending_upload', 'uploading',
                        'pending_relay', 'relay_transferring'
                    ]))
                else:
                    query = query.filter(cls.status == status_filter)

            if search_word:
                valid_id = (len(search_word) <= 19 and search_word.isascii() and search_word.isdecimal()
                            and 0 < int(search_word) <= 9223372036854775807)
                columns = {'title': cls.title, 'file_name': cls.file_name, 'link': cls.magnet}
                if search_scope == 'id':
                    query = query.filter(cls.id == int(search_word) if valid_id else cls.id.is_(None))
                elif search_scope in columns:
                    query = query.filter(columns[search_scope].like(f"%{search_word}%"))
                else:
                    conditions = [column.like(f"%{search_word}%") for column in columns.values()]
                    if valid_id:
                        conditions.append(cls.id == int(search_word))
                    query = query.filter(or_(*conditions))

            total_count = query.count()

            import math
            total_pages = max(1, math.ceil(total_count / page_size)) if page_size > 0 else 1
            if page > total_pages:
                page = total_pages

            # 활성 큐 조회(active) 시 실제 진행 중인 작업을 최우선으로 배치
            if status_filter == 'active':
                status_priority = case(
                    (cls.status.in_(['local_staging', 'uploading', 'relay_transferring']), 1),
                    (cls.status == 'downloading', 2),
                    (cls.status.in_(['pending_local_staging', 'downloaded', 'waiting_transporter', 'pending_upload', 'pending_relay']), 3),
                    (cls.status == 'pending', 4),
                    else_=5
                )
                items = query.order_by(status_priority, desc(cls.id)).limit(page_size).offset((page - 1) * page_size).all()
            else:
                items = query.order_by(desc(cls.id)).limit(page_size).offset((page - 1) * page_size).all()

            return {
                'success': True,
                'list': [it.as_dict() for it in items],
                'paging': FeederUtil.get_paging_info(total_count, page, page_size)
            }
        except Exception as e:
            logger.error(f"[ModelDownload] web_list 쿼리 오류: {e}")
            return {'success': False, 'list': [], 'paging': None}

        finally:
            try:
                db.session.remove()
            except Exception:
                pass


class ModelDownloadBlock(ModelBase):
    """다운로드 행을 삭제해도 유지되는 콘텐츠 차단 및 임시 파일 정리 기록."""
    P = P
    __tablename__ = f'{PACKAGE_NAME}_download_block'
    __table_args__ = {'mysql_collate': 'utf8_general_ci'}
    __bind_key__ = PACKAGE_NAME

    content_key = db.Column(db.String(64), primary_key=True)
    title = db.Column(db.String)
    created_time = db.Column(db.DateTime, default=datetime.now)
    cleanup = db.Column(db.JSON, nullable=True)
    error_message = db.Column(db.Text, nullable=True)

    @staticmethod
    def key(infohash=None, magnet=None):
        value = FeederUtil.extract_info_hash(magnet or '') or (infohash or '').lower()
        if len(value) == 32 and not (magnet or '').lower().startswith('ed2k:'):
            try:
                value = base64.b32decode(value.upper()).hex()
            except ValueError:
                pass
        identity = f'hash:{value}' if value else f'link:{(magnet or "").strip()}'
        return hashlib.sha256(identity.encode('utf-8')).hexdigest()


class ModelDownloadStat(ModelBase):
    P = P
    __tablename__ = f'{PACKAGE_NAME}_download_stat'
    __table_args__ = {'mysql_collate': 'utf8_general_ci'}
    __bind_key__ = PACKAGE_NAME

    id = db.Column(db.Integer, primary_key=True)
    stat_type = db.Column(db.String, index=True)
    stat_key = db.Column(db.String, index=True)
    stat_value = db.Column(db.Float, default=0.0)
    timestamp = db.Column(db.BigInteger, index=True)
    download_id = db.Column(db.Integer, nullable=True, index=True)
    attempt_id = db.Column(db.String, nullable=True, index=True)

    def __init__(self, stat_type: str, stat_key: str, stat_value: float, timestamp: int,
                 download_id=None, attempt_id=None):
        self.stat_type = stat_type
        self.stat_key = stat_key
        self.stat_value = float(stat_value)
        self.timestamp = int(timestamp)
        self.download_id = download_id
        self.attempt_id = attempt_id
