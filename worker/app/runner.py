"""Feeder가 제출한 작업을 실행하고 Rclone 생명주기를 관리한다."""

import fcntl
import json
import logging
import os
from pathlib import Path
import selectors
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections import deque

from rclone_logging import FileQuota, URLCopy, header_args, redact_url_error, remote_path

from .jobs import validate_payload
from .configuration import Configurations


logger = logging.getLogger(__name__)


class Worker:
    def __init__(self, settings, store):
        self.settings, self.store = settings, store
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._threads = set()
        self._threads_lock = threading.Lock()
        self._dispatcher = None
        self._lock = None
        self.started = False
        self.failure = False
        self.failure_callback = None

    def start(self):
        if self.started:
            return
        descriptor = os.open(str(self.settings.database) + '.runner.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(descriptor)
            raise RuntimeError('동일 DB의 워커가 이미 실행 중입니다.') from None
        self._lock = descriptor
        try:
            self.store.recover()
            self._stop.clear()
            self.failure = False
            self.started = True
            # 동시 전송 수는 Feeder가 제어하고 워커는 접수한 작업마다 실행 스레드를 만든다.
            self._dispatcher = threading.Thread(target=self._loop, name='worker-dispatcher', daemon=True)
            self._dispatcher.start()
            self.store.worker_status(True)
        except Exception:
            self.stop()
            raise

    def notify(self):
        self._wake.set()

    def stop(self):
        self._stop.set()
        self.notify()
        deadline = time.monotonic() + 15
        if self._dispatcher is not None:
            self._dispatcher.join(timeout=max(0, deadline-time.monotonic()))
        with self._threads_lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=max(0, deadline-time.monotonic()))
        if (self._dispatcher is not None and self._dispatcher.is_alive()) or any(thread.is_alive() for thread in threads):
            # 스레드가 DB/프로세스를 소유하는 동안 실행 잠금을 해제하지 않는다.
            self.failure = True
            raise RuntimeError('실행 중인 워커가 종료되지 않았습니다.')
        self._threads.clear()
        self._dispatcher = None
        try:
            if self.started:
                self.store.worker_status(False, self.failure)
        finally:
            if self._lock is not None:
                os.close(self._lock)
                self._lock = None
            self.started = False

    def _loop(self):
        try:
            while not self._stop.is_set():
                try:
                    job = self.store.claim()
                except sqlite3.Error as exc:
                    logger.warning('작업 저장소 조회 지연 · 다음 순회에서 재확인: %s', exc)
                    self._wake.wait(.5)
                    self._wake.clear()
                    continue
                if job is None:
                    self._wake.wait(.5)
                    self._wake.clear()
                    continue
                thread = threading.Thread(target=self._run_job, args=(job,), name='worker-job-' + job['job_id'], daemon=True)
                with self._threads_lock:
                    self._threads.add(thread)
                try:
                    thread.start()
                except Exception:
                    with self._threads_lock:
                        self._threads.discard(thread)
                    self.store.finish(job['job_id'], None, '작업 실행 스레드를 시작하지 못했습니다.')
                    raise
        except Exception:
            self._fail('작업 워커 중단')

    def _fail(self, message):
        """치명적인 실행기 오류만 기존 메인 종료 경로에 한 번 알린다."""
        with self._threads_lock:
            first_failure = not self.failure
            self.failure = True
        self._stop.set()
        self.notify()
        logger.exception(message)
        if first_failure and self.failure_callback is not None:
            self.failure_callback()
        try:
            self.store.worker_status(False, True)
        except Exception:
            logger.error('워커 중단 상태 이벤트를 기록하지 못했습니다.')

    def _run_job(self, job):
        try:
            self._execute(job)
        except sqlite3.Error as exc:
            logger.warning('작업 %s 저장소 처리 지연 · 전송 상태 재확인: %s', job['job_id'], exc)
        except Exception:
            self._fail('작업 실행 중단')
        finally:
            with self._threads_lock:
                self._threads.discard(threading.current_thread())

    @staticmethod
    def _terminate(process, force=False):
        try:
            os.killpg(process.pid, signal.SIGKILL if force else signal.SIGTERM)
        except ProcessLookupError:
            pass

    def command(self, job, entry=None):
        options = Configurations(self.store.database, self.store.events).get(job['config_version'])['rclone']
        # 검증해 저장한 작업별 값만 적용하고 경로는 -- 뒤에 둔다.
        return [str(self.settings.rclone_binary), '--config', str(self.settings.rclone_config),
            'copyurl' if entry else 'copy', *(['--urls'] if entry else []),
            '--transfers', str(job.get('rclone_transfers', options['transfers'])),
            *job['rclone_extra_args'],
            '--stats', f"{options['stats_interval_seconds']}s", '--stats-log-level', 'INFO',
            '--use-json-log', '--log-level', 'INFO',
            *[value for pattern in job.get('exclude_patterns', []) for value in ('--exclude', pattern)],
            *(['--drive-impersonate', job['drive_impersonate']] if job.get('drive_impersonate') else []),
            *header_args((entry or {}).get('headers', {})),
            '--', entry['csv'] if entry else job['source'], job['destination']]

    def _execute(self, job):
        process = None
        selector = selectors.DefaultSelector()
        error = None
        errors = []
        quota = FileQuota()
        url_mode = job.get('source_kind', 'remote') == 'url_files'
        transfer = URLCopy(FileQuota) if url_mode else None
        reading_urls = url_mode
        allow_fallback = False
        secrets = ()
        header_secrets = set()
        last_error = None

        def charged():
            return (transfer if url_mode else quota).charged_bytes()

        def remember(message, level='error'):
            detail = str(message)
            if reading_urls:
                detail = redact_url_error(detail, secrets)
            if detail:
                if level in ('warning', 'notice'):
                    logger.warning('작업 %s: %s', job['job_id'], detail)
                else:
                    logger.error('작업 %s: %s', job['job_id'], detail)
                errors.append(detail)

        def consume(line):
            nonlocal last_error
            try:
                try:
                    log = json.loads(line)
                except ValueError:
                    text = line.decode('utf-8', errors='replace') if isinstance(line, (bytes, bytearray)) else line
                    if any(word in text.lower() for word in ('error', 'failed', 'fatal')):
                        remember(text)
                        if reading_urls:
                            transfer.ambiguous = True
                    elif any(word in text.lower() for word in ('warning', 'notice')):
                        remember(text, level='warning')
                    return
                if not isinstance(log, dict):
                    return
                if reading_urls:
                    transfer.observe(log)
                else:
                    quota.observe(log)
                if isinstance(log.get('stats'), dict):
                    self.store.accounting(job['job_id'], charged())
                    self.store.progress(job['job_id'], log['stats'])
                    if log['stats'].get('lastError') and log['stats']['lastError'] != last_error:
                        remember(log['stats']['lastError'])
                        last_error = log['stats']['lastError']
                level = str(log.get('level', '')).lower()
                if level in ('error', 'critical', 'fatal', 'warning', 'notice'):
                    remember(line.decode('utf-8', errors='replace') if isinstance(line, (bytes, bytearray)) else line, level=level)
            except (ValueError, TypeError, OverflowError):
                pass

        def stopped():
            current = self.store.get(job['job_id'])
            return self._stop.is_set() or not current or current['cancel_requested'] or current['status'] != 'running'

        def wait_source():
            while not stopped():
                files = self.store.take_source(job['job_id'])
                if files is not None:
                    return files
                self._stop.wait(.2)
            raise RuntimeError('소스 공급 대기 중 전송이 중단됐습니다.')

        def fetch(paths):
            nonlocal allow_fallback
            if paths is not None:
                self.store.request_source(job['job_id'], paths)
            source = wait_source()
            allow_fallback = isinstance(source, dict)
            if allow_fallback:
                if source.get('error'):
                    raise ValueError(source['error'])
                return source['files']
            return source

        def execute_urls(filename, headers, batch):
            nonlocal secrets
            header_secrets.update(headers.values())
            secrets = [file['url'] for file in batch.files] + list(header_secrets)
            return execute(self.command(job, {'csv': filename, 'headers': headers}))

        def execute(command):
            nonlocal process, last_error
            if stopped():
                return False, '전송이 중단됐습니다.'
            errors.clear()
            last_error = None
            if process is not None:
                self._terminate(process, force=True)
                process.wait()
                process.stderr.close()
            process = subprocess.Popen(
                [sys.executable, '-B', '-m', 'app.child', str(os.getpid())] + command,
                cwd=Path(__file__).resolve().parents[1], stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True,
                env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'),
            )
            os.set_blocking(process.stderr.fileno(), False)
            selector.register(process.stderr, selectors.EVENT_READ)
            eof, forced, termination = False, False, None
            tail = bytearray()
            while True:
                if termination is None and stopped():
                    termination = time.monotonic()
                    self._terminate(process)
                if termination is not None and not forced and time.monotonic()-termination >= 5:
                    self._terminate(process, force=True)
                    forced = True
                if not eof:
                    for key, _ in selector.select(timeout=.2):
                        data = os.read(key.fileobj.fileno(), 16384)
                        if not data:
                            selector.unregister(key.fileobj)
                            eof = True
                            break
                        tail.extend(data)
                        while b'\n' in tail:
                            line, _, remainder = tail.partition(b'\n')
                            tail[:] = remainder
                            consume(line)
                else:
                    time.sleep(.05)
                if process.poll() is not None and eof:
                    if tail:
                        consume(tail)
                    break
            if termination is not None:
                if reading_urls:
                    transfer.ambiguous = True
                    transfer.interrupted = True
                return False, '전송이 중단됐습니다.'
            if reading_urls:
                transfer.observe({'rclone_exit_code': process.returncode})
            message = ''
            if process.returncode:
                message = f'Rclone 종료 코드 {process.returncode}'
                if errors:
                    message += '\n' + '\n'.join(errors)
            return process.returncode == 0, message

        try:
            validate_payload({k: job[k] for k in ('job_id', 'source', 'destination', 'config_version', 'exclude_patterns', 'drive_impersonate', 'rclone_transfers', 'rclone_extra_args', 'session_id', 'source_kind') if k in job}, self.settings)
            if not stopped():
                if url_mode:
                    try:
                        success, output = transfer.run(fetch, execute_urls)
                    except ValueError as exc:
                        success, output = False, redact_url_error(str(exc), secrets)
                    if not success and allow_fallback and not stopped() and transfer.can_fallback(output):
                        self.store.request_source(job['job_id'], None, rclone_fallback=True)
                        path = wait_source()['fallback_source']
                        try:
                            source_name, _ = remote_path(path)
                            allowed = (self.settings.validate_remotes(source_types=('webdav',))
                                       if job['source'].startswith('cd2:/') else self.settings.validate_remotes())
                            if source_name not in allowed['source']:
                                path = None
                            if source_name == job['destination'].split(':', 1)[0]:
                                path = None
                        except ValueError:
                            path = None
                        if not path:
                            self.store.rclone_fallback(job['job_id'], 'skipped')
                        elif not stopped() and self.store.rclone_fallback(job['job_id'], 'started'):
                            reading_urls = False
                            quota = transfer.begin_fallback()
                            success, output = execute(self.command(dict(job, source=path)))
                            if success:
                                quota.stats_seen = True
                            self.store.rclone_fallback(job['job_id'], 'completed' if success else 'failed')
                    if success:
                        if transfer.total:
                            self.store.progress(job['job_id'], {'bytes': transfer.total, 'totalBytes': transfer.total, 'speed': 0})
                else:
                    # 기존 리모트 복사에서만 원본 파일 목록을 조회한다.
                    quota = FileQuota.inspect_source([
                        str(self.settings.rclone_binary), '--config', str(self.settings.rclone_config),
                        'lsjson', '--recursive', '--files-only', '--no-modtime', '--no-mimetype',
                        '--contimeout', '10s', '--timeout', '15s', '--retries', '1', '--low-level-retries', '1',
                        *[value for pattern in job.get('exclude_patterns', []) for value in ('--exclude', pattern)],
                        '--', job['source']], stopped=stopped)
                    success, output = execute(self.command(job))
                if not success:
                    error = output
            else:
                error = '서비스 종료 또는 작업 취소로 전송 시작이 중단됐습니다.'
        except Exception as exc:
            detail = redact_url_error(str(exc), secrets) if reading_urls else str(exc)
            logger.error('작업 %s 실행 예외 %s: %s', job['job_id'], type(exc).__name__, detail)
            error = f'{type(exc).__name__}: {detail}'
            if url_mode and not reading_urls:
                try:
                    self.store.rclone_fallback(job['job_id'], 'failed')
                except sqlite3.Error:
                    logger.exception('작업 %s의 폴백 상태 저장 실패', job['job_id'])
        finally:
            if process is not None:
                self._terminate(process, force=True)
                process.wait()
                process.stderr.close()
            selector.close()
        if error:
            logger.error('작업 %s: %s', job['job_id'], error)
        try:
            self.store.accounting(job['job_id'], charged() if process is not None else 0)
            self.store.finish(job['job_id'], process.returncode if process is not None else None, error)
        except Exception as exc:
            logger.exception('작업 %s 결과 저장 미확인 · 기존 작업 ID 유지: %s', job['job_id'], exc)
