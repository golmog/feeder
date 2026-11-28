"""Rclone 옵션 검증·오류 분류·파일별 전송량 정산을 제공한다."""

import re
import csv
import os
from contextlib import contextmanager
import json
import math
import subprocess
import tempfile
import time
from urllib.parse import unquote, urlsplit


HTTP_FALLBACK_MESSAGES = {
    'started': 'HTTP 전송 실패로 Rclone 리모트 전송 시작',
    'completed': 'Rclone 리모트 전송 완료',
    'failed': 'Rclone 리모트 전송 실패',
    'skipped': 'Rclone 원본 경로를 확인하지 못해 폴백 생략',
}


def remote_path(value):
    """Rclone에 넘길 리모트 이름과 검증된 상대 경로를 반환한다."""
    if not isinstance(value, str) or not 1 <= len(value) <= 4096:
        raise ValueError('Rclone 리모트 경로가 유효하지 않습니다.')
    match = re.fullmatch(r'([A-Za-z0-9_-]+):(.+)', value)
    if not match:
        raise ValueError('Rclone 리모트 경로가 필요합니다.')
    decoded = match[2]
    for _ in range(3):
        decoded = unquote(decoded)
    if (decoded.startswith(('/', '\\')) or not decoded.strip('/') or
            any(p in ('.', '..') for p in decoded.replace('\\', '/').split('/')) or
            any(ord(c) < 32 or ord(c) == 127 or 0xD800 <= ord(c) <= 0xDFFF for c in decoded)):
        raise ValueError('Rclone 상대 경로가 유효하지 않습니다.')
    return match[1], decoded


def redact_url_error(text, secrets=()):
    """직접 URL 전송 오류에서 서명 URL과 요청 헤더 값만 가린다."""
    mask = '[인증 정보 숨김]'
    for value in sorted({v for v in secrets if v}, key=len, reverse=True):
        text = text.replace(value, mask)
        text = text.replace(json.dumps(value, ensure_ascii=False)[1:-1], mask)
    return re.sub(r'https?://[^\s"<>?]+\?[^\s"<>]+', mask, text)


def http_failure_origin(message):
    lower = str(message or '').lower()
    if re.search(r'googleapi:|google drive|destination|failed to (?:write|upload)|'
                 r'storagequota|ratelimitexceeded|insufficient.?permissions|mkdir', lower):
        return 'destination'
    if re.search(r'failed to open source|error opening source|failed to copy url|'
                 r'copyurl failed:\s*[45]\d\d\b|원본 (?:다운로드 )?링크 (?:발급 실패|가 없습니다)', lower):
        return 'source'
    if re.search(r'quota|rate.?limit|permission denied|\b(?:access|operation) denied\b', lower):
        return 'destination'
    return None


def validate_extra_args(arguments):
    """성능 플래그 허용 목록 없이 argv 구조와 Feeder 소유 설정만 보호한다."""
    if type(arguments) is not list or len(arguments) > 128:
        raise ValueError('Rclone 추가 옵션은 최대 128개 인자의 문자열 목록이어야 합니다.')
    result, may_have_value, total = [], False, 0
    owned = {'--config', '--drive-impersonate', '--transfers',
             '--rc', '--rc-addr', '--rc-user', '--rc-pass', '--rc-htpasswd'}
    for token in arguments:
        if (type(token) is not str or not token or len(token) > 4096 or
                any(ord(char) < 32 or ord(char) == 127 or 0xD800 <= ord(char) <= 0xDFFF
                    for char in token)):
            raise ValueError('Rclone 추가 옵션에 유효하지 않은 문자열이 있습니다.')
        total += len(token)
        if total > 16384 or token == '--':
            raise ValueError('Rclone 추가 옵션의 길이 또는 경계가 유효하지 않습니다.')
        flag = re.fullmatch(r'-{1,2}[A-Za-z][A-Za-z0-9_-]*(?:=.*)?', token)
        if flag:
            if token.split('=', 1)[0].lower() in owned:
                raise ValueError('Rclone 실행 경로·인증·전용 전송 수·관리 서버 옵션은 Feeder 설정에서 지정합니다.')
            may_have_value = '=' not in token
        elif not may_have_value:
            raise ValueError('Rclone 추가 옵션에는 플래그와 해당 값만 지정할 수 있습니다.')
        else:
            may_have_value = False
        result.append(token)
    return result








def classify_auth_error(message, source=None, destination=None):
    """Use explicit operations or filesystem paths verified against both endpoints."""
    def matches_endpoint(filesystem, endpoint):
        if not isinstance(endpoint, str):
            return False
        # Rclone may initialize an ancestor of the requested path.
        root = filesystem.rstrip('/')
        return endpoint.rstrip('/') == root or endpoint.startswith(
            root if root.endswith(':') else root + '/')

    matches = []
    for line in str(message or '').splitlines():
        try:
            entry = json.loads(line)
            if isinstance(entry, dict) and isinstance(entry.get('msg'), str):
                line = entry['msg']
        except (ValueError, TypeError):
            pass
        text = line.lower()
        if re.search(r'\b(?:403|404|429|500|502|503|504)\b|timeout|timed out|connection reset|connection refused|network is unreachable', text):
            continue
        source_open = bool(re.search(r'failed to open source object|error opening source', text))
        destination_open = bool(re.search(r'googleapi:|google drive|destination', text))
        locked = bool(re.search(r'account (?:is |has been )?(?:locked|suspended|banned)', text))
        unauthorized = bool(re.search(r'\b401\b', text))
        if not (locked or unauthorized):
            continue
        origin = 'source' if source_open and not destination_open else 'destination' if destination_open and not source_open else 'unknown'
        filesystems = re.findall(r'failed to create file system for "([^"\n]+)"', line, re.IGNORECASE)
        if filesystems:
            filesystem_origin = 'unknown'
            if len(filesystems) == 1 and source and destination:
                source_match = matches_endpoint(filesystems[0], source)
                destination_match = matches_endpoint(filesystems[0], destination)
                if source_match != destination_match:
                    filesystem_origin = 'source' if source_match else 'destination'
            if (source_open or destination_open) and origin != filesystem_origin:
                origin = 'unknown'
            else:
                origin = filesystem_origin
        matches.append((origin, 'AUTH_ACCOUNT_LOCKED' if locked else 'AUTH_UNAUTHORIZED'))
    if not matches:
        return None
    origins = {origin for origin, _ in matches}
    origin = next(iter(origins)) if len(origins) == 1 else 'unknown'
    code = 'AUTH_ACCOUNT_LOCKED' if all(code == 'AUTH_ACCOUNT_LOCKED' for _, code in matches) else 'AUTH_UNAUTHORIZED'
    return {'category': 'authentication', 'scope': 'engine', 'code': code,
            'action': 'disable_engine', 'origin': origin,
            'message': '계정 잠금' if code == 'AUTH_ACCOUNT_LOCKED' else '인증 오류 (401)'}


def classify_error(message):
    """상태 코드만으로 원본 오류를 Drive 오류로 오인하지 않는다."""
    text = str(message or '').lower()
    if 'storagequotaexceeded' in text:
        return 'DRIVE_STORAGE_QUOTA'
    if ('failed to open source object' in text or 'error opening source' in text or
            re.search(r'copyurl failed:\s*404\b', text) or
            ('alldebrid' in text and ('not found' in text or 'server not allowed' in text))):
        return 'SOURCE_UNAVAILABLE'
    drive = 'googleapi:' in text or 'google drive' in text
    if 'ratelimitexceeded' in text or (drive and ('rate limit' in text or re.search(r'\b429\b', text))):
        return 'DRIVE_RATE_LIMIT'
    if drive and re.search(r'\b(?:500|502|503)\b', text):
        return 'DRIVE_SERVER_ERROR'
    if any(word in text for word in ('timeout', 'timed out', 'connection reset', 'unexpected eof',
                                      'connection refused', 'network is unreachable')) or re.search(r'\beof\b', text):
        return 'NETWORK_ERROR'
    return 'UNKNOWN_ERROR'


class FileQuota:
    """일부라도 전송한 파일의 전체 크기를 집계하며 불명확하면 예약량을 보존한다."""

    def __init__(self, sizes=None):
        self.sizes = sizes or {}
        self.started = {}
        self.covered = {}
        self.bytes = 0
        self.stats_seen = False
        self.unknown = False
        self.failed = set()
        self.source_failure = False

    @classmethod
    def inspect_source(cls, command, stopped=None):
        # 메타데이터만 조회하며 대량 목록은 메모리에 적재하지 않는다.
        try:
            with tempfile.TemporaryFile() as output:
                process = subprocess.Popen(command, stdout=output, stderr=subprocess.DEVNULL)
                deadline = time.monotonic() + 30
                try:
                    while process.poll() is None:
                        if time.monotonic() >= deadline or (stopped and stopped()):
                            return cls()
                        time.sleep(.2)
                finally:
                    if process.poll() is None:
                        process.kill()
                    process.wait()
                if process.returncode or output.tell() > 4 * 1024 * 1024:
                    return cls()
                output.seek(0)
                rows = json.load(output)
            if not isinstance(rows, list):
                return cls()
            sizes = {row['Path']: int(row['Size']) for row in rows
                     if not row.get('IsDir') and int(row.get('Size', -1)) >= 0}
            return cls(sizes)
        except (OSError, ValueError, TypeError, KeyError, subprocess.TimeoutExpired):
            return cls()

    def observe(self, log):
        error_type = classify_error(' '.join(str(log.get(key) or '') for key in ('msg', 'error')))
        if error_type == 'SOURCE_UNAVAILABLE':
            self.source_failure = True
            self.failed.discard(log.get('object'))
        stats = log.get('stats')
        if isinstance(stats, dict):
            value = stats.get('bytes')
            if type(value) in (int, float) and math.isfinite(value) and value >= 0:
                self.stats_seen = True
                self.bytes = max(self.bytes, int(value))
            for entry in stats.get('transferring') or []:
                if isinstance(entry, dict) and (entry.get('bytes') or 0) > 0:
                    self._start(entry.get('name'), entry.get('size'), entry['bytes'])
        if 'copied (' in str(log.get('msg', '')).lower():
            name = log.get('object')
            self._start(name, log.get('size'))
            if name in self.started:
                self.covered[name] = self.started[name]
        if (log.get('level') in ('error', 'critical') and log.get('object') and
                error_type != 'SOURCE_UNAVAILABLE'):
            self.failed.add(log['object'])

    def _start(self, name, size=None, transferred=0):
        if not isinstance(name, str):
            self.unknown = True
            return
        size = self.sizes.get(name, size)
        if type(size) not in (int, float) or not math.isfinite(size) or size < 0:
            self.unknown = True
            return
        self.started[name] = max(self.started.get(name, 0), int(size))
        self.covered[name] = max(self.covered.get(name, 0), int(transferred))

    def charged_bytes(self):
        if self.bytes > 0:
            for name in self.failed:
                self._start(name)
        if self.unknown or (self.bytes > 0 and not self.started):
            return None
        if not self.stats_seen and not self.started and not self.source_failure:
            return None
        if self.bytes > sum(self.covered.values()):
            return None
        return sum(self.started.values())

def validate_files(files):
    if not isinstance(files, list) or not files:
        raise ValueError('직접 전송할 파일 목록이 없습니다.')
    result, paths = [], set()
    for entry in files:
        if not isinstance(entry, dict):
            raise ValueError('파일 정보가 유효하지 않습니다.')
        path, url, size, headers = (entry.get(k) for k in ('relative_path', 'url', 'size', 'headers'))
        if (not isinstance(path, str) or not path or path.startswith(('/', '\\')) or '\\' in path or
                any(p in ('', '.', '..') for p in path.split('/')) or path in paths or
                any(ord(c) < 32 or ord(c) == 127 for c in path)):
            raise ValueError('파일 상대 경로가 유효하지 않거나 중복되었습니다.')
        parsed = urlsplit(url) if isinstance(url, str) else None
        if (not parsed or parsed.scheme not in ('http', 'https') or not parsed.hostname or
                parsed.username or parsed.password or any(ord(c) < 32 or ord(c) == 127 for c in url)):
            raise ValueError('HTTP(S) 원본 URL이 필요합니다.')
        if type(size) is not int or not 0 <= size <= 2**63 - 1:
            raise ValueError('확인된 파일 바이트 크기가 필요합니다.')
        if (not isinstance(headers, dict) or any(not isinstance(k, str) or
                not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", k) or not isinstance(v, str) or
                any(ord(c) < 32 or ord(c) == 127 for c in v) for k, v in headers.items())):
            raise ValueError('다운로드 헤더 형식이 유효하지 않습니다.')
        paths.add(path)
        result.append(dict(relative_path=path, size=size, url=url, headers=dict(headers)))
    if sum(f['size'] for f in result) > 2**63 - 1:
        raise ValueError('전체 파일 크기가 너무 큽니다.')
    return result


def _glob(pattern):
    """Rclone 경로 glob의 앵커·슬래시·별표·대안·정규식 의미를 유지한다."""
    result = '^' if pattern.startswith('/') else r'(?:^|/)'
    pattern = pattern.lstrip('/')
    i, braces = 0, 0
    while i < len(pattern):
        c = pattern[i]
        if pattern.startswith('{{', i):
            end = pattern.index('}}', i + 2)
            result += '(?:' + pattern[i+2:end] + ')'
            i = end + 2
            continue
        if c == '*':
            end = i + 1
            while end < len(pattern) and pattern[end] == '*':
                end += 1
            if end - i > 2:
                raise ValueError('Rclone 제외 패턴에 별표가 너무 많습니다.')
            result += '.*' if end - i == 2 else '[^/]*'
            i = end
            continue
        if c == '?':
            result += '[^/]'
        elif c == '[':
            end = pattern.index(']', i + 1)
            content = pattern[i+1:end]
            if content.startswith(('!', '^')):
                content = '^/' + content[1:]
            result += '[' + content + ']'
            i = end
        elif c == '{':
            braces += 1
            result += '(?:'
        elif c == '}':
            braces -= 1
            result += ')'
        elif c == ',' and braces:
            result += '|'
        elif c == '\\':
            i += 1
            result += re.escape(pattern[i])
        else:
            result += re.escape(c)
        i += 1
    if braces:
        raise ValueError('Rclone 제외 패턴의 중괄호가 맞지 않습니다.')
    return re.compile(result + '$')


def select_files(files, patterns, relative_paths=None):
    """URL 발급 전에 API 메타데이터에 기존 제외 패턴을 적용한다."""
    rules = [_glob(pattern) for pattern in patterns]
    wanted = None if relative_paths is None else set(relative_paths)
    selected = []
    for entry in files:
        path = entry['relative_path']
        directories = [path[:i+1] for i, char in enumerate(path) if char == '/']
        if wanted is not None and path not in wanted:
            continue
        if not any(rule.search(value) for rule in rules for value in [path, *directories]):
            selected.append(entry)
    return selected


def header_args(headers):
    return [arg for key, value in headers.items() for arg in
            (['--user-agent', value] if key.lower() == 'user-agent' else ['--header-download', key + ': ' + value])]


@contextmanager
def manifest_csv(files):
    descriptor, name = tempfile.mkstemp(prefix='feeder-copyurl-', suffix='.csv')
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8', newline='') as stream:
            csv.writer(stream).writerows((f['url'], f['relative_path']) for f in files)
        yield name
    finally:
        os.unlink(name)


class URLCopy:
    """파일 성공이 진전되는 동안 명확한 소스 만료 subset만 다시 요청한다."""

    def __init__(self, quota_factory):
        self.quota_factory = quota_factory
        self.quota = quota_factory({})
        self.quota.stats_seen = True
        self.sizes, self.completed = {}, set()
        self.files, self.expired, self.copied = [], set(), set()
        self.ambiguous = False
        self.total = 0
        self.source_failed = self.destination_failed = self.interrupted = False
        self.fallback_quota = None

    def can_fallback(self, output):
        origins = {http_failure_origin(line) for line in str(output or '').splitlines()}
        return (not self.interrupted and not self.destination_failed and 'destination' not in origins and
                (self.source_failed or 'source' in origins))

    def begin_fallback(self):
        self.fallback_quota = self.quota_factory(self.sizes)
        return self.fallback_quota

    def charged_bytes(self):
        amount = self.quota.charged_bytes()
        other = self.fallback_quota
        if other is None:
            return amount
        if amount is None or other.charged_bytes() is None:
            return None
        # 같은 파일은 어느 경로에서 전송을 시작했든 전체 크기를 한 번만 반영한다.
        return sum(max(self.quota.started.get(name, 0), other.started.get(name, 0))
                   for name in self.quota.started.keys() | other.started.keys())

    def observe(self, log):
        if not isinstance(log, dict):
            return
        if log.get('rclone_exit_code', 0) < 0:
            self.ambiguous = True
            self.interrupted = True
        names = {f['relative_path'] for f in self.files}
        name = log.get('object') or log.get('relative_path')
        if name not in names:
            matches = [f['relative_path'] for f in self.files if name == f['url']]
            name = matches[0] if len(matches) == 1 else None
        if name:
            log['object'] = name
        message = ' '.join(str(log.get(k) or '') for k in ('msg', 'error'))
        lower = message.lower()
        if 'copied (' in lower and name:
            self.copied.add(name)
        if log.get('level') in ('error', 'critical', 'fatal'):
            origin = http_failure_origin(message)
            self.source_failed |= origin == 'source'
            self.destination_failed |= origin == 'destination'
            source = bool(re.search(r'failed to open source|error opening source|failed to copy url', lower))
            expiry = bool(re.search(r'(?:url|link|signature|token|request|authentication).{0,60}expired|expired.{0,60}(?:url|link|signature|token|request)|request has expired', lower))
            destination = bool(re.search(r'googleapi:|google drive|destination|quota|ratelimit|storagequota', lower))
            if name and source and expiry and not destination:
                self.expired.add(name)
            elif name or destination or not re.search(r'not all urls copied|attempt \d+/\d+ failed', lower):
                self.ambiguous = True
        stats = log.get('stats')
        if isinstance(stats, dict):
            stats = dict(stats)
            base = sum(self.sizes[p] for p in self.completed)
            stats['bytes'] = base + min(sum(f['size'] for f in self.files), max(0, int(stats.get('bytes') or 0)))
            stats['totalBytes'] = self.total
            speed = stats.get('speed') or 0
            stats['eta'] = max(0, self.total - stats['bytes']) / speed if speed > 0 else None
            log['stats'] = stats
        self.quota.observe(log)
        source_open_failed = (log.get('level') in ('error', 'critical', 'fatal') and
            not re.search(r'googleapi:|google drive|destination', lower) and
            re.search(r'copyurl failed:\s*[45]\d\d\b|failed to open source object|error opening source', lower))
        if (name in self.expired or source_open_failed) and name not in self.quota.started:
            self.quota.failed.discard(name)

    def run(self, fetch, execute):
        files = validate_files(fetch(None))
        self.sizes = {f['relative_path']: f['size'] for f in files}
        self.total = sum(self.sizes.values())
        self.quota = self.quota_factory(self.sizes)
        self.quota.stats_seen = True
        while True:
            previous_count = len(self.completed)
            groups = {}
            for file in files:
                groups.setdefault(tuple(sorted(file['headers'].items())), []).append(file)
            retry, last_output = set(), ''
            for headers, batch in groups.items():
                self.files, self.expired, self.copied, self.ambiguous = batch, set(), set(), False
                self.source_failed = False
                with manifest_csv(batch) as filename:
                    success, last_output = execute(filename, dict(headers), self)
                paths = {f['relative_path'] for f in batch}
                if success:
                    self.copied = paths
                elif self.ambiguous or not self.expired or self.copied & self.expired:
                    return False, last_output
                else:
                    # copyurl --urls는 모든 URL 실행을 기다리고 실패마다 CSV 상대 경로를 기록한다.
                    # 성공 INFO를 내지 않는 RcatSize도 있으므로 명확한 실패의 여집합을 사용한다.
                    self.copied = paths - self.expired
                self.completed.update(self.copied)
                for name in self.copied:
                    self.quota._start(name, self.sizes[name], self.sizes[name])
                self.quota.stats_seen = True
                retry.update(self.expired if not success else ())
            if not retry:
                return True, last_output
            if len(self.completed) == previous_count:
                return False, last_output
            self.source_failed = True
            files = validate_files(fetch(sorted(retry)))
            if ({f['relative_path'] for f in files} != retry or
                    any(self.sizes[f['relative_path']] != f['size'] for f in files)):
                raise ValueError('재발급 파일의 상대 경로 또는 크기가 기존 목록과 다릅니다.')
