from .model_crawl import ModelCrawlItem
from .setup import P, db, logger
from .util_base import FeederUtil
from .util_crawl import CrawlUtil


class CrawlAPIError(RuntimeError):
    """원문 응답과 인증정보가 없는, 로그에 표시할 API 오류."""


def fetch_api_items(hook, site_info, board, board_key, max_page, max_id, is_test, max_count, scheduler_cfg, save_item):
    """사이트 훅의 목록을 기존 수집 결과와 저장 경로에 연결한다."""
    site = site_info['NAME']
    scope = CrawlUtil._fs_scope
    if P.ModelSetting.get_bool('crawl_task_stop_flag'):
        scope.crawl_result = dict(status='success', received_pages=0, failed_pages=0)
        return []
    scope.crawl_result = dict(status='failed', received_pages=0, failed_pages=1)
    try:
        rows = hook.on_fetch_items(site_info, board, max_page, is_test, max_count, scheduler_cfg)
    except CrawlAPIError as exc:
        logger.warning('[TaskCrawl] [%s: %s] API 수집 실패: %s', site, board_key, exc)
        return None
    except Exception as exc:
        logger.warning('[TaskCrawl] [%s: %s] API 훅 실행 실패 (%s)', site, board_key, type(exc).__name__)
        return None
    if not isinstance(rows, list):
        logger.warning('[TaskCrawl] [%s: %s] 정상 API 목록을 받지 못했습니다.', site, board_key)
        return None

    force_char_id = 'USING_POST_CHAR_ID' in site_info.get('EXTRA', [])
    allow_duplicate = P.ModelSetting.get_bool('crawl_allow_duplicate_magnet')
    items = []
    for row in rows:
        FeederUtil.cooperate()
        if P.ModelSetting.get_bool('crawl_task_stop_flag') or (is_test and 0 < max_count <= len(items)):
            break
        if not isinstance(row, dict):
            continue
        post_id, title, url = row.get('id'), row.get('title'), row.get('url')
        if (type(post_id) not in (str, int) or not str(post_id).strip() or
                not isinstance(title, str) or not isinstance(url, str)):
            continue
        post_id = str(post_id).strip()
        links = row.get('magnet') or []
        files = row.get('download') or []
        if not isinstance(links, list) or not isinstance(files, list):
            continue
        magnets = [link for link in links if isinstance(link, str) and link.lower().startswith(('magnet:', 'ed2k://'))]
        downloads = [file for file in files if isinstance(file, dict) and file.get('link') and file.get('filename')]
        item = dict(row, id=post_id, magnet=magnets, download=downloads, torrent_info=row.get('torrent_info'))
        if not is_test:
            numeric = not force_char_id and post_id.isdecimal()
            if numeric and max_id > 0 and int(post_id) <= max_id:
                break
            key = {'post_id': int(post_id)} if numeric else {'post_char_id': post_id}
            existing = ModelCrawlItem.get(site=site, board=board_key, **key)
            db.session.rollback()
            if existing:
                continue
            if magnets and not allow_duplicate:
                duplicate = ModelCrawlItem.is_exist_magnet(magnets)
                db.session.rollback()
                if duplicate:
                    continue
            if magnets or downloads:
                save_item(site, board_key, item, force_char_id=not numeric)
        items.append(item)
    # 페이지네이션은 훅 소관이므로 공통 수신 수는 정상 목록 반환 한 번을 뜻한다.
    scope.crawl_result = dict(status='success', received_pages=1, failed_pages=0)
    return items
