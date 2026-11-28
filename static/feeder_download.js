// =============================================================================
// DOWNLOAD 모듈 전용 스크립트 (Queue & List & Setting 통합)
// =============================================================================
// FF 공통 스크립트가 덮어쓰기 전에 Feeder 목록 함수를 보관한다.
window.__feederDownloadListSearch = window.globalRequestSearch;
window.__feederDownloadListPaging = window.make_page_html;

var sse_source = null;
var feeder_dashboard = null;
var queue_page_closed = false;
var queue_page_started = false;
var queue_page_generation = 0;
var queue_scroll_restoration = null;
var download_activity_request = null;
var pipeline_control_request = null;
var pipeline_control_change_request = null;
var cached_download_list = [];
var pipeline_control_timer = null;
var pipeline_control_loading = false;
var pipeline_control_changing = false;
var pipeline_control_version = 0;
var last_pipeline_control = null;
var pipeline_control_sse_time = 0;
var download_activity_source = null;
var download_activity_timer = null;
var download_activity_poll_timer = null;
var download_activity_cursor = 0;
var download_activity_last_time = 0;
var download_activity_received = 0;
var download_activity_loading = false;

var current_downloaders = [];
var current_profiles = [];
var current_accounts = [];
var available_feeds = [];
var modal_profile_feeds = [];
var modal_profile_chain = [];
var modal_profile_settings = {};
var modal_engine_destinations = {};
var available_engine_schemas = [];
var available_transporter_schemas = [];
var download_list_filter_ids = ['feed_select', 'engine_select'];
var download_list_restore_scroll = 0;
var download_list_request_generation = 0;

// 새 검색과 페이지 이동은 이미 요청한 부분 갱신보다 우선한다.
function init_download_list_search() {
  var commonSearch = window.globalRequestSearch;
  var firstSearch = true;
  window.globalRequestSearch = function (page, preserveScroll) {
    if (preserveScroll === true) {
      return refresh_download_list_in_place();
    }
    download_list_request_generation++;
    if (firstSearch) firstSearch = false;
    else {
      download_list_restore_scroll = 0;
      localStorage.setItem(sub + '_scroll_y', '0');
    }
    commonSearch(page, false);
  };
}

function restore_download_list_scroll() {
  var y = download_list_restore_scroll;
  download_list_restore_scroll = 0;
  if (y > 0) setTimeout(function () { window.scrollTo({top:y, behavior:'instant'}); }, 10);
}

function download_list_view_query() {
  var query = {};
  $('#form_search').serializeArray().forEach(function (field) { query[field.name] = field.value; });
  query.page = localStorage.getItem(sub + '_current_page') || '1';
  query.search_word = (query.search_word || '').trim();
  return query;
}

function refresh_download_list_in_place(scrollY) {
  var tbody = $('#download_list_tbody')[0];
  if (!tbody) return;
  var generation = ++download_list_request_generation;
  var searchPending = current_search_xhr;
  function request() {
    if (generation !== download_list_request_generation) return;
    var query = download_list_view_query();
    var signature = JSON.stringify(query);
    var savedY = scrollY == null ? window.scrollY || 0 : scrollY;
    function currentView() {
      return generation === download_list_request_generation && signature === JSON.stringify(download_list_view_query());
    }
    $.ajax({
      url: '/' + package_name + '/ajax/' + sub + '/web_list',
      type: 'POST', dataType: 'json', cache: false, global: false, data: query,
      success: function (data) {
        if (!currentView()) return;
        if (!data || data.success === false || !Array.isArray(data.list) || !data.paging) {
          notify('다운로드 목록을 갱신하지 못했습니다.', 'warning');
          return;
        }
        var paging = data.paging;
        var previous = current_data && current_data.paging;
        var beforeUpdateY = window.scrollY;
        var restoreY = searchPending ? beforeUpdateY : savedY;
        update_download_list_rows(tbody, data.list);
        current_data = data;
        var page = String(paging.current_page || paging.page || query.page);
        if (page !== query.page) localStorage.setItem(sub + '_current_page', page);
        if (!previous || ['current_page', 'total_page', 'start_page', 'end_page', 'prev_page', 'next_page'].some(function (key) {
          return previous[key] !== paging[key];
        })) make_page_html(paging);
        if (window.scrollY !== beforeUpdateY && window.scrollY !== restoreY) {
          window.scrollTo({top: restoreY, behavior: 'instant'});
        }
      },
      error: function () {
        if (currentView()) notify('다운로드 목록을 갱신하지 못했습니다.', 'warning');
      }
    });
  }
  if (searchPending) searchPending.always(request);
  else request();
}

function capture_download_list_action_refresh() {
  var generation = download_list_request_generation;
  var scrollY = window.scrollY || 0;
  return function () {
    refresh_download_list_in_place(generation === download_list_request_generation ? scrollY : undefined);
  };
}

function update_worker_network_help() {
  var general = $('input[name="worker_network_mode"]:checked').val() === 'general';
  $('#worker_network_help').text(general
    ? '일반 LAN·공인 IP·도메인을 사용할 수 있습니다. 예: https://worker.example.net, http://192.168.0.10:8000'
    : 'Tailscale 또는 루프백 주소를 사용합니다. 예: http://100.64.0.10:8000');
  $('#worker_connection_url').attr('placeholder', general ? 'https://worker.example.net' : 'http://100.64.0.10:8000');
}
$(document).on('change', 'input[name="worker_network_mode"]', update_worker_network_help);

$(document).on('click', '#test_remote_worker_btn, #save_remote_worker_btn', function () {
  var save = this.id === 'save_remote_worker_btn';
  var buttons = $('#test_remote_worker_btn, #save_remote_worker_btn');
  buttons.prop('disabled', true);
  $('#remote_worker_result').text(save ? '연결 설정을 저장합니다…' : '워커 접속과 인증을 확인합니다…');
  $.ajax({url: '/' + package_name + '/ajax/' + sub + '/' + (save ? 'save_remote_worker' : 'test_remote_worker'), type: 'POST', timeout: 30000,
    data: {worker_url: $('#worker_connection_url').val().trim(), worker_token: $('#worker_connection_token').val().trim(),
      worker_network_mode: $('input[name="worker_network_mode"]:checked').val() || 'tailscale'},
    success: function (data) {
      var message = !save && data.ret === 'success' && !data.updating
        ? data.msg + ' · 연결 테스트에 성공했습니다. 변경 내용을 유지하려면 ‘연결 설정 저장’을 눌러주세요. 상단 ‘설정 저장’과는 별개입니다.'
        : data.msg;
      $('#remote_worker_result').text(message);
      if (save && data.ret === 'success') $('#worker_connection_token').val('').attr('placeholder', '저장된 토큰 사용 · 변경할 때만 입력');
      $.notify(data.msg, {type: data.ret === 'success' ? 'success' : 'warning'});
    },
    error: function () { $('#remote_worker_result').text('워커 연결 상태를 확인하지 못했습니다. 서버 상태와 네트워크 연결을 확인해주세요.'); },
    complete: function () { buttons.prop('disabled', false); }
  });
});
var dl_engine_editor = null;
var dl_trans_editor = null;

var TRANSPORTER_SKELETON = '# -*- coding: utf-8 -*-\n' +
  'from feeder.setup import logger\n' +
  'from feeder.util_download import BaseTransporter\n\n' +
  'class CustomTransporter(BaseTransporter):\n' +
  '    TRANSPORTER_ID = "custom_trans"\n' +
  '    TRANSPORTER_NAME = "커스텀 이송 핸들러"\n\n' +
  '    CONFIG_SCHEMA = [\n' +
  '        {"name": "target_path", "label": "대상 경로", "type": "text", "default": "/data/target"}\n' +
  '    ]\n\n' +
  '    def transport(self, item, source_path: str, dest_config: dict) -> tuple[bool, str, str]:\n' +
  '        logger.info(f"이송 실행: {item.title} -> {dest_config.get(\'target_path\')}")\n' +
  '        return True, "completed", "이송 완료"\n';

// -----------------------------------------------------------------------------
// 초기화 분기 (Queue 화면 vs List 화면 vs Setting 화면 자동 감지)
// -----------------------------------------------------------------------------
$(document).ready(function () {
  update_worker_network_help();
  try {
    sync_feeder_header_navbar();
  } catch (err) {}

  // Queue 대시보드 화면 진입 시
  if ($('#active_queue_tbody').length > 0) {
    start_queue_page();
    try {
      localStorage.setItem('feeder_last_download_page', 'queue');
      sync_feeder_header_navbar();
    } catch (err) {}

    load_retry_profiles();

  }

  // List 다운로드 이력 화면 진입 시
  if ($('#download_list_tbody').length > 0) {
    try {
      localStorage.setItem('feeder_last_download_page', 'list');
      sync_feeder_header_navbar();
    } catch (err) {}

    var saved_status = localStorage.getItem(sub + '_status_filter') || 'all';
    var saved_size = localStorage.getItem(sub + '_page_size') || '25';
    var saved_word = localStorage.getItem(sub + '_search_word') || '';
    var saved_page = localStorage.getItem(sub + '_current_page') || '1';
    var saved_scroll = Math.max(0, parseInt(localStorage.getItem(sub + '_scroll_y'), 10) || 0);
    download_list_restore_scroll = saved_scroll;
    window.globalRequestSearch = window.__feederDownloadListSearch;
    window.make_page_html = window.__feederDownloadListPaging;
    init_download_list_search();
    window.addEventListener('pagehide', function () {
      localStorage.setItem(sub + '_scroll_y', String(window.scrollY || 0));
    });

    $('#status_filter').val(saved_status);
    $('#page_size').val(saved_size);
    $('#search_word').val(saved_word);
    set_download_search_scope(localStorage.getItem(sub + '_download_search_scope'));

    load_retry_profiles();
    load_download_list_filters(saved_page);
  }

  // Setting 화면 진입 시
  if ($('#downloader_list_tbody').length > 0) {
    try {
      localStorage.setItem('feeder_last_download_page', 'setting');
      sync_feeder_header_navbar();
    } catch (err) {}

    use_collapse('download_use_local_staging');
    use_collapse('download_use_gdrive_pool');
    use_collapse('download_gdrive_use_impersonate');

    load_all_download_config();
    init_dl_engine_editor();
    init_dl_trans_editor();
    restore_active_subtab('download');
    setTimeout(function () { restore_active_subtab('download'); }, 80);
  }
});

// -----------------------------------------------------------------------------
// [DOWNLOAD: LIST 필터 옵션]
// -----------------------------------------------------------------------------
function load_download_list_filters(page) {
  var titles = {feed_select: '전체 피드', engine_select: '전체 엔진'};
  var filterChanged = false;
  download_list_filter_ids.forEach(function (id) { $('#' + id).prop('disabled', true); });
  function finish(data) {
    download_list_filter_ids.forEach(function (id) {
      var values = data && data.success && Array.isArray(data[id]) ? data[id] : [];
      var select = $('#' + id).empty();
      function append(value, label) {
        var option = document.createElement('option');
        option.value = value;
        option.textContent = label;
        select.append(option);
      }
      append('all', titles[id]);
      values.forEach(function (value) { append(value, value); });
      var saved = localStorage.getItem(sub + '_' + id) || 'all';
      var selected = values.indexOf(saved) >= 0 ? saved : 'all';
      if (saved !== selected) { page = '1'; filterChanged = true; }
      select.val(selected).prop('disabled', false);
      localStorage.setItem(sub + '_' + id, selected);
    });
    if (filterChanged) {
      download_list_restore_scroll = 0;
      localStorage.setItem(sub + '_scroll_y', '0');
    }
    window.globalRequestSearch(page, false);
  }
  $.ajax({url: '/' + package_name + '/ajax/' + sub + '/list_filter_options', type: 'POST', dataType: 'json',
    success: finish, error: function () { finish(null); }});
}

// [DOWNLOAD: QUEUE 대시보드 로직]
function format_download_activity_time(timestamp) {
  var date = new Date(timestamp);
  return [date.getHours(), date.getMinutes(), date.getSeconds()].map(function (value) {
    return String(value).padStart(2, '0');
  }).join(':');
}

function render_download_activity(data) {
  if (!data || !Array.isArray(data.entries)) return;
  download_activity_received = Date.now();
  var container = document.getElementById('download_activity_logs');
  if (!container) return;
  data.entries.forEach(function (entry) {
    if (entry.id <= download_activity_cursor) return;
    download_activity_cursor = entry.id;
    download_activity_last_time = entry.timestamp * 1000;
    var row = document.createElement('div');
    row.style.whiteSpace = 'pre-wrap';
    row.className = entry.level === 'error' ? 'text-danger' : (entry.level === 'warning' ? 'text-warning' : '');
    row.textContent = format_download_activity_time(download_activity_last_time) +
      ' [' + entry.stage + '] ' + entry.message;
    container.appendChild(row);
    while (container.children.length > 200) container.removeChild(container.firstChild);
  });
  if ($('#download_activity_follow').is(':checked')) container.scrollTop = container.scrollHeight;
  update_download_activity_time();
}

function update_download_activity_time() {
  var now = Date.now();
  var activity = download_activity_last_time ? '마지막 작업 활동 ' + Math.max(0, Math.floor((now - download_activity_last_time) / 1000)) + '초 전' : '아직 기록된 작업 활동이 없습니다.';
  var received = download_activity_received ? ' · 마지막 수신 ' + Math.max(0, Math.floor((now - download_activity_received) / 1000)) + '초 전' : '';
  $('#download_activity_summary').text(activity + received);
}

function init_download_activity() {
  if (queue_page_closed || download_activity_timer) return;
  var generation = queue_page_generation;
  var current = function () { return !queue_page_closed && generation === queue_page_generation; };
  var url = '/' + package_name + '/api/' + sub + '/activity' + (apikey ? '?apikey=' + encodeURIComponent(apikey) : '');
  download_activity_timer = setInterval(update_download_activity_time, 1000);
  var poll = function () {
    if (!current() || download_activity_loading || (download_activity_source && Date.now() - download_activity_received < 10000)) return;
    download_activity_loading = true;
    download_activity_request = $.ajax({url: url, data: {snapshot: '1', after: download_activity_cursor}, dataType: 'json', global: false, timeout: 10000})
      .done(function (data) {
        if (!current()) return;
        render_download_activity(data);
        $('#download_activity_connection').text('HTTP 수신 · SSE 연결과 독립 갱신').attr('data-state', 'ready');
      })
      .fail(function () {
        if (current()) $('#download_activity_connection').text('활동 기록 갱신 지연 · 재시도 중').attr('data-state', 'stale');
      })
      .always(function () {
        if (!current()) return;
        download_activity_loading = false;
        download_activity_request = null;
      });
  };
  // SSE 첫 메시지를 기다리지 않고 로그도 먼저 읽는다.
  poll();
  download_activity_poll_timer = setInterval(poll, 3000);
  if (typeof enable_sse !== 'undefined' && enable_sse && window.EventSource) {
    var streamUrl = url + (url.indexOf('?') >= 0 ? '&' : '?') + 'after=' + download_activity_cursor;
    download_activity_source = new EventSource(streamUrl);
    download_activity_source.onopen = function () { if (current()) $('#download_activity_connection').text('SSE 연결됨'); };
    download_activity_source.onmessage = function (event) {
      if (!current()) return;
      try {
        render_download_activity(JSON.parse(event.data));
        $('#download_activity_connection').text('SSE 연결됨').attr('data-state', 'ready');
      } catch (err) { $('#download_activity_connection').text('수신 데이터 확인 실패').attr('data-state', 'error'); }
    };
    download_activity_source.onerror = function () {
      if (current()) $('#download_activity_connection').text('SSE 재연결 중 · HTTP로 보완').attr('data-state', 'stale');
    };
    download_activity_source.addEventListener('activity_error', function () {
      if (current()) $('#download_activity_connection').text('활동 기록 조회 재시도 중').attr('data-state', 'error');
    });
  }
}

$(document).on('click', '#download_activity_clear', function () {
  $('#download_activity_logs').empty();
});

function init_sse_listener() {
  if (!window.EventSource) return;
  if (sse_source) sse_source.close();
  var generation = queue_page_generation;
  var connected = false;
  var sseUrl = '/' + package_name + '/api/' + sub + '/sse?version=2' + (apikey ? '&apikey=' + encodeURIComponent(apikey) : '');
  sse_source = new EventSource(sseUrl);
  sse_source.onopen = function () {
    if (queue_page_closed || generation !== queue_page_generation) return;
    $('#sse_status_badge').hide();
    if (connected && feeder_dashboard) feeder_dashboard.refresh(feeder_dashboard.pageState === 'error');
    connected = true;
  };
  sse_source.onmessage = function (event) {
    if (queue_page_closed || generation !== queue_page_generation || !feeder_dashboard) return;
    try {
      var data = JSON.parse(event.data);
      if (data.version === 2 && data.kind === 'refresh') feeder_dashboard.poll();
    } catch (err) {}
  };
  sse_source.onerror = function () {
    if (!queue_page_closed && generation === queue_page_generation) $('#sse_status_badge').text('SSE 재연결 중 · HTTP 갱신 유지').show();
  };
}

function start_queue_page() {
  if (!$('#active_queue_tbody').length || (queue_page_started && !queue_page_closed)) return;
  queue_page_generation++;
  if (window.history && 'scrollRestoration' in window.history) {
    queue_scroll_restoration = window.history.scrollRestoration;
    window.history.scrollRestoration = 'manual';
  }
  queue_page_started = true;
  queue_page_closed = false;
  download_activity_loading = false;
  pipeline_control_loading = false;
  pipeline_control_changing = false;
  pipeline_control_sse_time = 0;
  if (!feeder_dashboard) feeder_dashboard = new FeederDashboard();
  feeder_dashboard.start();
  init_download_activity();
  if (last_pipeline_control) render_pipeline_control(last_pipeline_control);
  refresh_pipeline_control();
  pipeline_control_timer = setInterval(refresh_pipeline_control, 3000);
  if (typeof enable_sse !== 'undefined' && enable_sse && window.EventSource) init_sse_listener();
}

window.addEventListener('pageshow', function (event) {
  // BFCache 복귀도 새 큐 진입: 첫 40건과 최상단에서 시작한다.
  if (event.persisted === true && queue_page_closed) start_queue_page();
  if (queue_page_started && !queue_page_closed && window.scrollTo) {
    window.scrollTo({top:0, behavior:'instant'});
    var generation = queue_page_generation;
    if (window.requestAnimationFrame) window.requestAnimationFrame(function () {
      if (!queue_page_closed && generation === queue_page_generation) window.scrollTo({top:0, behavior:'instant'});
    });
  }
});

window.addEventListener('pagehide', function () {
  if (queue_scroll_restoration !== null && window.history) {
    window.history.scrollRestoration = queue_scroll_restoration;
    queue_scroll_restoration = null;
  }
  queue_page_closed = true;
  queue_page_started = false;
  queue_page_generation++;
  pipeline_control_version++;
  if (feeder_dashboard) feeder_dashboard.close();
  if (download_activity_request) download_activity_request.abort();
  if (pipeline_control_request) pipeline_control_request.abort();
  if (pipeline_control_change_request) pipeline_control_change_request.abort();
  download_activity_request = pipeline_control_request = pipeline_control_change_request = null;
  download_activity_loading = pipeline_control_loading = pipeline_control_changing = false;
  if (download_activity_source) { download_activity_source.close(); download_activity_source = null; }
  if (download_activity_timer) { clearInterval(download_activity_timer); download_activity_timer = null; }
  if (download_activity_poll_timer) { clearInterval(download_activity_poll_timer); download_activity_poll_timer = null; }
  if (pipeline_control_timer) {
    clearInterval(pipeline_control_timer);
    pipeline_control_timer = null;
  }
  if (sse_source) {
    try { sse_source.close(); } catch (e) {}
    sse_source = null;
  }
});

function render_upload_queue_count(counts) {
  var current = counts.upload_current === undefined ? '—' : counts.upload_current;
  var total = counts.upload_total === undefined ? (counts.uploading === undefined ? '—' : counts.uploading) : counts.upload_total;
  $('#stat_uploading').text(current + ' / ' + total);
}

function render_pipeline_control(control) {
  if (last_pipeline_control && control.observed_at < last_pipeline_control.observed_at) return;
  last_pipeline_control = control;
  var labels = {
    idle: '작업 실행 대기 중',
    running: '작업 실행 중',
    stopping: '중단 예약됨 · 진행 중인 작업이 끝나면 중단합니다',
    paused: '작업 중단됨 · Feeder 업로드가 종료되어 FF를 재시작할 수 있습니다'
  };
  $('#pipeline_control_status').text(control.single_item_id
    ? '작업 #' + control.single_item_id + ' 개별 실행 중 · 전체 중단 유지'
    : (labels[control.state] || '작업 상태 확인 중...'));
  $('.queue_action_btn[data-action="execute_single"]').prop('disabled', control.state !== 'paused');
  $('#pipeline_pause_btn').toggle(!control.pause_requested).prop('disabled', pipeline_control_changing);
  $('#pipeline_resume_btn').toggle(!!control.pause_requested).prop('disabled', pipeline_control_changing)
    .html('<i class="fa fa-play mr-1"></i>' + (control.state === 'stopping' && !control.single_item_id ? '중단 예약 취소' : '작업 재개'));
}

function refresh_pipeline_control() {
  if (queue_page_closed || pipeline_control_loading || pipeline_control_changing) return;
  if (last_pipeline_control && sse_source && sse_source.readyState === 1 &&
      pipeline_control_sse_time && Date.now() - pipeline_control_sse_time < 10000) return;
  pipeline_control_loading = true;
  var version = pipeline_control_version;
  var generation = queue_page_generation;
  pipeline_control_request = $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/pipeline_control_state',
    type: 'POST', data: {dashboard_version: '2'}, dataType: 'json', timeout: 10000, global: false
  }).done(function (data) {
    if (queue_page_closed || version !== pipeline_control_version) return;
    if (data.ret === 'success' && data.counts) render_upload_queue_count(data.counts);
    if (data.ret === 'success' && data.control) render_pipeline_control(data.control);
    else pipeline_control_unavailable();
  }).fail(function () {
    if (!queue_page_closed && version === pipeline_control_version) pipeline_control_unavailable();
  }).always(function () {
    if (queue_page_closed || generation !== queue_page_generation) return;
    pipeline_control_loading = false;
    pipeline_control_request = null;
  });
}

function pipeline_control_unavailable() {
  $('#pipeline_control_status').text('작업 상태를 확인할 수 없습니다. 연결을 확인하세요.');
  $('#pipeline_pause_btn, #pipeline_resume_btn').prop('disabled', true);
  $('.queue_action_btn[data-action="execute_single"]').prop('disabled', true);
}

$('#pipeline_pause_btn, #pipeline_resume_btn').click(function () {
  if (pipeline_control_changing) return;
  var command = this.id === 'pipeline_pause_btn' ? 'pause_pipeline' : 'resume_pipeline';
  if (command === 'resume_pipeline' && last_pipeline_control && last_pipeline_control.pipeline_locked) {
    $('#pipeline_resume_owner').val(last_pipeline_control.pipeline_owner);
    $('#pipeline_finished_confirm').prop('checked', false);
    $('#pipeline_recover_resume_btn').prop('disabled', true);
    $('#pipeline_resume_modal').modal('show');
    return;
  }
  change_pipeline_control(command);
});

$('#pipeline_finished_confirm').change(function () {
  $('#pipeline_recover_resume_btn').prop('disabled', !$(this).is(':checked'));
});

$('#pipeline_continue_btn').click(function () {
  if (pipeline_control_changing) return;
  $('#pipeline_resume_modal').modal('hide');
  change_pipeline_control('resume_pipeline');
});

$('#pipeline_recover_resume_btn').click(function () {
  if (pipeline_control_changing) return;
  if (!$('#pipeline_finished_confirm').is(':checked')) {
    notify('이전 Celery 작업과 실제 전송이 종료됐는지 먼저 확인해주세요.', 'warning');
    return;
  }
  var owner = $('#pipeline_resume_owner').val();
  $('#pipeline_resume_modal').modal('hide');
  change_pipeline_control('resume_pipeline', {recover_lock: 'true', confirm_finished: 'true', expected_owner: owner});
});

function change_pipeline_control(command, data) {
  if (pipeline_control_changing) return;
  pipeline_control_changing = true;
  pipeline_control_version += 1;
  var version = pipeline_control_version;
  $('#pipeline_pause_btn, #pipeline_resume_btn').prop('disabled', true);
  pipeline_control_change_request = $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/' + command,
    type: 'POST', data: data || {}, dataType: 'json', timeout: 10000
  }).done(function (data) {
    if (queue_page_closed || version !== pipeline_control_version) return;
    if (data.control) {
      render_pipeline_control(data.control);
      notify(data.msg || (data.ret === 'success' ? '작업 상태를 변경했습니다.' : '현재 상태를 다시 확인해주세요.'),
        data.ret === 'success' ? 'info' : 'warning');
    } else {
      last_pipeline_control = null;
      pipeline_control_unavailable();
      notify(data.msg || '작업 상태 변경에 실패했습니다.', 'warning');
    }
  }).fail(function () {
    if (queue_page_closed || version !== pipeline_control_version) return;
    last_pipeline_control = null;
    pipeline_control_unavailable();
    notify('작업 상태 변경 결과를 확인하지 못했습니다. 상태를 다시 조회합니다.', 'warning');
  })
    .always(function () {
      if (queue_page_closed || version !== pipeline_control_version) return;
      pipeline_control_changing = false;
      pipeline_control_change_request = null;
      if (last_pipeline_control) render_pipeline_control(last_pipeline_control);
      refresh_pipeline_control();
    });
}

function request_active_queue() {
  if (!queue_page_closed && feeder_dashboard) feeder_dashboard.refresh();
}

function queue_escape_html(value) {
  return String(value == null ? '' : value).replace(/[&<>"']/g, function (character) {
    return {'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[character];
  });
}

function queue_progress_percent(value) {
  var percent = Number(value);
  if (!Number.isFinite(percent)) return 0;
  return Math.round(Math.max(0, Math.min(100, percent)) * 10) / 10;
}

function queue_eta_text(value) {
  var raw = String(value == null ? '' : value).trim();
  if (!raw) return '';
  // Rclone 통계가 ETA 뒤에 이어져도 첫 줄의 시간값만 표시한다.
  var text = raw.split(/[\r\n]/, 1)[0].replace(
    /(?:,\s*|\s+)(?:Checks|Transferred|Errors|Elapsed time)\s*:.*$/i, ''
  ).trim();
  var seconds;
  if (/^\d+(?:\.\d+)?$/.test(text)) {
    // 원격 워커와 JSON 통계는 초 숫자를 보낸다.
    seconds = Math.ceil(Number(text));
  } else {
    // Rclone 문자열은 h/m/s 조합으로 전달된다.
    var parts = text.match(/^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?$/i);
    if (!parts || !parts[0]) return '';
    seconds = Math.ceil(Number(parts[1] || 0) * 3600 +
      Number(parts[2] || 0) * 60 + Number(parts[3] || 0));
  }
  if (!Number.isSafeInteger(seconds)) return '';
  var hours = Math.floor(seconds / 3600);
  var minutes = Math.floor(seconds % 3600 / 60);
  var remaining = seconds % 60;
  var result = [];
  if (hours) result.push(hours + 'h');
  if (minutes) result.push(minutes + 'm');
  if (remaining || !result.length) result.push(remaining + 's');
  return result.join('');
}

function render_queue_speed_badge(speeds) {
  var labels = (speeds || []).map(function (item) {
    var name = item.engine_name || '엔진';
    return {name:queue_escape_html(name.length <= 4 ? name.toUpperCase() : name), speed:format_bytes(item.speed) + '/s'};
  });
  var text = '다운로드: — (속도 정보 없음)';
  if (labels.length === 1) text = labels[0].name + ' 다운로드: ' + labels[0].speed;
  else if (labels.length > 1) text = '다운로드: ' + labels.map(function (item) {
    return item.name + ': ' + item.speed;
  }).join(' | ');
  $('#queue_engine_speed_badge').html('<i class="fa fa-arrow-circle-o-down mr-1"></i>' + text);
}

function pending_upload_label(item) {
  if (item.remote_submission === 'accepted') return '원격 접수됨 · 상태 확인 대기';
  if (item.remote_submission === 'uncertain') return '원격 접수 확인 대기';
  return '업로드 대기';
}

// downloaded는 엔진 완료 또는 로컬 스테이징 완료를 함께 나타내므로 소스 위치로 UI만 구분한다.
function downloaded_source_label(item) {
  var path = String(item.local_path || '');
  var stagingPath = (item.upload_state || {}).staging_local_path;
  if (item.staging_completed || (stagingPath && stagingPath === path)) return '로컬 스테이징 완료';
  if (path.charAt(0) === '/' || /^[A-Za-z]:[\\/]/.test(path)) return '로컬 다운로드 완료';
  if (/^[A-Za-z][A-Za-z0-9+.-]*:/.test(path)) return '엔진 다운로드 완료';
  return '다운로드 완료';
}

function render_queue_rows(list, activeStage, queueTime) {
  var tbody = $('#active_queue_tbody');
  if (!tbody.length) return;
  if (!list || list.length === 0) {
    cached_download_list = [];
    render_queue_rows.signatures = {};
    tbody.html('<tr><td colspan="3" class="py-4 text-muted">현재 진행 중인 활성 작업이 없습니다.</td></tr>');
    return;
  }

  cached_download_list = list.slice();
  // 전역 DB 단계가 우선이다. 컨텍스트 없는 이전 호출에만 로딩된 행을 사용한다.
  var stages = ['uploading', 'local_staging', 'relay_transferring'];
  var waiting = {uploading:'pending_upload', local_staging:'pending_local_staging', relay_transferring:'pending_relay'};
  if (activeStage === undefined) activeStage = stages.find(function (stage) {
    return list.some(function (item) { return item.status === stage; });
  });
  if (stages.indexOf(activeStage) >= 0) {
    stages.splice(stages.indexOf(activeStage), 1);
    stages.unshift(activeStage);
  }
  var order = stages.concat(stages.map(function (stage) { return waiting[stage]; }),
    ['downloaded', 'waiting_transporter', 'downloading', 'pending']);
  order.splice(order.indexOf('pending_upload') + 1, 0, 'upload_held');
  var ranks = {};
  order.forEach(function (status, rank) { ranks[status] = rank; });
  function rank(item) {
    if (String(item.row_key || '').startsWith('engine:')) return 99;
    return ranks[item.status] === undefined ? 99 : ranks[item.status];
  }
  function progress(item) {
    return queue_sort_progress(item.sort_progress === undefined ? item.progress : item.sort_progress);
  }
  function deferred(item) {
    // 브라우저 시계 대신 DB 응답의 공통 관측 시각을 사용한다.
    return !!(queueTime && item.upload_retry_after && item.upload_retry_after.replace(' ', 'T') > queueTime);
  }
  list = list.slice().sort(function (a, b) {
    var priority = Number(Boolean(b.pikpak_vip_priority)) - Number(Boolean(a.pikpak_vip_priority));
    if (priority) return priority;
    var rankA = rank(a), rankB = rank(b);
    if (rankA !== rankB) return rankA - rankB;
    if (rankA < 99 && ['uploading', 'local_staging', 'downloading'].indexOf(a.status) >= 0) {
      var progressA = progress(a), progressB = progress(b);
      if (progressA !== null && progressB === null) return -1;
      if (progressA === null && progressB !== null) return 1;
      if (progressA !== null && progressA !== progressB) return progressB - progressA;
    }
    if (rankA < 99 && ['pending_upload', 'pending_local_staging'].indexOf(a.status) >= 0) {
      var deferredA = deferred(a), deferredB = deferred(b);
      if (deferredA !== deferredB) return deferredA ? 1 : -1;
      if (a.status === 'pending_upload') {
        var timeA = (a.last_status_time || '').replace(' ', 'T'), timeB = (b.last_status_time || '').replace(' ', 'T');
        if (timeA !== timeB) return timeA < timeB ? -1 : 1;
      }
    }
    var idA = Number(a.id), idB = Number(b.id);
    if (rankA < 99 && Number.isInteger(idA) && Number.isInteger(idB) && idA !== idB) return idA - idB;
    return String(a.row_key || ('db:' + a.id)).localeCompare(String(b.row_key || ('db:' + b.id)));
  });

  var currentRows = {}, signatures = {}, renderedIds = {}, ordered = [];
  var oldOrder = [];
  tbody.children('tr[data-queue-id]').each(function () {
    var key = $(this).attr('data-queue-id'); currentRows[key] = this; oldOrder.push(key);
  });
  var previous = render_queue_rows.signatures || {};
  var transferSourceLabels = new Map([['http_url', 'HTTP'], ['rclone_remote', '리모트'], ['local_file', '로컬']]);
  var focus = document.activeElement;
  var focusedKey = focus && $(focus).closest('tr').attr('data-queue-id');
  var focusedAction = focus && $(focus).attr('data-action');
  for (var i = 0; i < list.length; i++) {
    var raw = list[i], rowKey = raw.row_key || ('db:' + raw.id);
    var signature = JSON.stringify(raw) + ':' + (last_pipeline_control ? last_pipeline_control.state : '');
    signatures[rowKey] = signature; renderedIds[rowKey] = true;
    if (previous[rowKey] === signature && currentRows[rowKey]) {
      ordered.push(currentRows[rowKey]); continue;
    }
    var it = {};
    Object.keys(raw).forEach(function (key) { it[key] = typeof raw[key] === 'string' ? queue_escape_html(raw[key]) : raw[key]; });
    var transferSourceLabel = it.transfer_active && !it.progress_stale && it.status !== 'relay_transferring'
      ? transferSourceLabels.get(it.transfer_source_type) : '';
    var transferSourceBadge = transferSourceLabel
      ? '<span class="badge badge-secondary ml-1">' + transferSourceLabel + '</span>' : '';
    var str = '';
    var statusBadge = '';
    if (it.status === 'pending') statusBadge = '<span class="badge badge-warning">대기 (Pending)</span>';
    else if (it.status === 'downloading') statusBadge = '<span class="badge badge-primary">다운로드</span>';
    else if (it.status === 'pending_local_staging' || it.status === 'local_staging') statusBadge = '<span class="badge badge-info">로컬 스테이징</span>';
    else if (it.status === 'pending_relay') statusBadge = '<span class="badge badge-warning">원격 릴레이 대기</span>';
    else if (it.status === 'relay_transferring') statusBadge = '<span class="badge badge-primary">원격 릴레이 전송 중</span>';
    else if (it.status === 'cancelled') statusBadge = '<span class="badge badge-secondary">삭제/취소</span>';
    else if (it.status === 'blocked') statusBadge = '<span class="badge badge-danger">차단</span>';
    else if (it.status === 'waiting_transporter') statusBadge = '<span class="badge badge-warning">이송 설정 복구 대기</span>';
    else if (it.status === 'downloaded') {
      var downloadedLabel = downloaded_source_label(it) + ' · 이송 대기';
      var downloadedColor = it.destination_type === 'rclone_simple' ? 'primary' : 'success';
      statusBadge = '<span class="badge badge-' + downloadedColor + '">' + downloadedLabel + '</span>';
    }
    else if (it.status === 'engine_unverified') statusBadge = '<span class="badge badge-warning">DB 연결 확인 중</span>';
    else if (it.status === 'engine_unmanaged' || it.status === 'ad_unmanaged') {
      var engBadgeName = it.current_engine_name || it.feed_name || '엔진';
      statusBadge = '<span class="badge badge-secondary">' + engBadgeName + ' 미등록 (잔여)</span>';
    }
    else if (it.status === 'pending_upload') statusBadge = '<span class="badge badge-warning">' + pending_upload_label(it) + '</span>';
    else if (it.status === 'upload_held') statusBadge = '<span class="badge badge-warning">업로드 보류</span>' +
      (it.hold_reason === 'pikpak_vip' ? '<div class="small text-warning">PikPak VIP 만료 · 복구 대기</div>' : '');
    else if (it.status === 'uploading') statusBadge = '<span class="badge badge-primary">업로드 중</span>';
    else if (it.status === 'completed') statusBadge = it.duplicate_of ? '<span class="badge badge-warning">중복 · 전송 생략</span>' : '<span class="badge badge-success">최종 완료</span>';
    else if (it.status === 'failed') statusBadge = '<span class="badge badge-danger">실패</span>';
    else statusBadge = '<span class="badge badge-secondary">' + it.status + '</span>';

    var engineInfo = it.current_engine_name ? '<br><small class="text-muted">엔진: ' + it.current_engine_name + '</small>' : '';
    var errorMsg = it.error_message ? '<div class="mt-1 small ' + (it.status === 'pending_upload' || it.duplicate_of ? 'text-warning' : 'text-danger') + ' font-weight-bold" style="white-space: pre-wrap; word-break: break-all;"><i class="fa fa-exclamation-triangle mr-1"></i>' + it.error_message + '</div>' : '';
    var timeStr = it.updated_time || it.created_time || '';
    var pathDisplay = '';
    if (it.status === 'engine_unverified' || it.status === 'engine_unmanaged' || it.status === 'ad_unmanaged') {
      pathDisplay = '<span class="text-muted"><i class="fa fa-cloud mr-1"></i>원격 클라우드 보관</span>';
    } else if (it.local_path) {
      pathDisplay = '<code style="white-space: pre-wrap;">' + it.local_path + '</code>';
    } else {
      pathDisplay = '<span class="text-muted">-</span>';
    }

    var detailHtml = '';

    // 1행: 피드명 + 제목
    detailHtml += '<div class="mb-1" style="word-break: break-all;">';
    detailHtml += '  <span class="badge badge-dark mr-1">' + (it.feed_name || 'Feed') + '</span>';
    detailHtml += '  <strong style="font-size: 0.95rem;">' + it.title + '</strong>';
    detailHtml += '</div>';

    // 2행: 파일명 (용량)과 저장 경로
    var fsizeText = it.file_size ? ' (' + format_bytes(it.file_size) + ')' : '';
    var nameAndSize = it.file_name
      ? '<span class="font-weight-bold text-info mr-2"><i class="fa fa-folder-open-o mr-1"></i>' + it.file_name + fsizeText + '</span>'
      : (fsizeText ? '<span class="badge badge-secondary mr-2"><i class="fa fa-database mr-1"></i>' + format_bytes(it.file_size) + '</span>' : '');

    detailHtml += '<div class="small text-muted d-flex justify-content-between align-items-center flex-wrap" style="line-height: 1.5;">';
    detailHtml += '  <div class="queue-file-location d-inline-flex align-items-center flex-wrap mr-2">';
    detailHtml +=      nameAndSize;
    detailHtml += '    <span class="mr-2"><i class="fa fa-hdd-o mr-1"></i>' + pathDisplay + '</span>';
    detailHtml += '  </div>';
    detailHtml += '</div>';

    // 3행: 진행 상태별 게이지 바 (다운로드 중 / 로컬 스테이징 / 업로드 실시간 노출)
    if (it.status === 'downloading') {
      var progVal = queue_progress_percent(it.progress);
      var speedStr = it.engine_stale ? '로딩 중' : it.download_speed ? format_bytes(it.download_speed) + '/s' : (it.speed_str || '0 B/s');
      var dlBytesStr = it.downloaded_bytes ? format_bytes(it.downloaded_bytes) : '0 B';
      var totalBytesStr = it.file_size ? format_bytes(it.file_size) : '확인 중';
      var rawEngineName = it.current_engine_name || it.engine_name || '';
      var engLabel = rawEngineName ? (rawEngineName.length <= 4 ? rawEngineName.toUpperCase() : rawEngineName) : '엔진';

      detailHtml += '<div class="mt-1 p-1 px-2 rounded" style="background: rgba(0, 123, 255, 0.06); border: 1px solid rgba(0, 123, 255, 0.15);">';
      detailHtml += '  <div class="d-flex justify-content-between align-items-center mb-1 small font-weight-bold">';
      detailHtml += '    <span class="text-primary" style="font-size: 0.82rem;"><i class="fa fa-arrow-circle-o-down mr-1"></i>' + engLabel + ' 다운로드 진행: ' + progVal + '% (' + dlBytesStr + ' / ' + totalBytesStr + ')</span>';
      detailHtml += '    <span class="badge badge-info"><i class="fa fa-tachometer mr-1"></i>' + speedStr + '</span>';
      detailHtml += '  </div>';
      detailHtml += '  <div class="progress" style="height: 12px; background-color: rgba(255, 255, 255, 0.15); border-radius: 3px;">';
      detailHtml += '    <div class="progress-bar progress-bar-striped progress-bar-animated bg-primary" role="progressbar" style="width: ' + progVal + '%; font-size: 0.72rem; line-height: 12px;" aria-valuenow="' + progVal + '" aria-valuemin="0" aria-valuemax="100">' + (progVal > 8 ? progVal + '%' : '') + '</div>';
      detailHtml += '  </div>';
      detailHtml += '</div>';
    } else if (it.status === 'local_staging') {
      var progVal = queue_progress_percent(it.progress);
      var speedStr = it.speed_str || (it.download_speed ? format_bytes(it.download_speed) + '/s' : '전송 준비중');
      var dlBytesStr = it.downloaded_bytes ? format_bytes(it.downloaded_bytes) : '0 B';
      var totalBytesStr = it.file_size ? format_bytes(it.file_size) : '확인 중';
      var etaText = queue_eta_text(it.eta);
      var etaStr = etaText ? ' (ETA: ' + etaText + ')' : '';

      detailHtml += '<div class="mt-1 p-1 px-2 rounded" style="background: rgba(23, 162, 184, 0.08); border: 1px solid rgba(23, 162, 184, 0.25);">';
      detailHtml += '  <div class="d-flex justify-content-between align-items-center mb-1 small font-weight-bold">';
      detailHtml += '    <span class="text-info" style="font-size: 0.82rem;"><i class="fa fa-hdd-o mr-1"></i>로컬 스테이징 수신: ' + progVal + '% (' + dlBytesStr + ' / ' + totalBytesStr + ')' + etaStr + '</span>';
      detailHtml += '    <span class="text-nowrap"><span class="badge badge-info"><i class="fa fa-tachometer mr-1"></i>' + speedStr + '</span>' + transferSourceBadge + '</span>';
      detailHtml += '  </div>';
      detailHtml += '  <div class="progress" style="height: 12px; background-color: rgba(255, 255, 255, 0.15); border-radius: 3px;">';
      detailHtml += '    <div class="progress-bar progress-bar-striped progress-bar-animated bg-info" role="progressbar" style="width: ' + progVal + '%; font-size: 0.72rem; line-height: 12px;" aria-valuenow="' + progVal + '" aria-valuemin="0" aria-valuemax="100">' + (progVal > 8 ? progVal + '%' : '') + '</div>';
      detailHtml += '  </div>';
      detailHtml += '</div>';
    } else if (it.status === 'uploading' || (it.transfer_active &&
        (it.status === 'relay_transferring' || (it.status === 'downloaded' && it.destination_type === 'rclone_simple')))) {
      var progVal = queue_progress_percent(it.progress);
      var speedStr = it.speed_str || (it.download_speed ? format_bytes(it.download_speed) + '/s' : '전송 준비중');
      var dlBytesStr = it.downloaded_bytes ? format_bytes(it.downloaded_bytes) : '0 B';
      var totalBytesStr = it.file_size ? format_bytes(it.file_size) : '확인 중';
      var etaText = queue_eta_text(it.eta);
      var etaStr = etaText ? ' (ETA: ' + etaText + ')' : '';
      var uploadTargetTitle = it.status === 'relay_transferring' ? '원격 릴레이 전송'
        : it.destination_type === 'rclone_simple' ? 'Rclone 전송 중' : 'Google Drive 업로드';

      detailHtml += '<div class="mt-1 p-1 px-2 rounded" style="background: rgba(40, 167, 69, 0.08); border: 1px solid rgba(40, 167, 69, 0.25);">';
      detailHtml += '  <div class="d-flex justify-content-between align-items-center mb-1 small font-weight-bold">';
      detailHtml += '    <span class="text-success" style="font-size: 0.82rem;"><i class="fa fa-cloud-upload mr-1"></i>' + uploadTargetTitle + ': ' + progVal + '% (' + dlBytesStr + ' / ' + totalBytesStr + ')' + etaStr + '</span>';
      detailHtml += '    <span class="text-nowrap"><span class="badge badge-success"><i class="fa fa-tachometer mr-1"></i>' + speedStr + '</span>' + transferSourceBadge + '</span>';
      detailHtml += '  </div>';
      detailHtml += '  <div class="progress" style="height: 12px; background-color: rgba(255, 255, 255, 0.15); border-radius: 3px;">';
      detailHtml += '    <div class="progress-bar progress-bar-striped progress-bar-animated bg-success" role="progressbar" style="width: ' + progVal + '%; font-size: 0.72rem; line-height: 12px;" aria-valuenow="' + progVal + '" aria-valuemin="0" aria-valuemax="100">' + (progVal > 8 ? progVal + '%' : '') + '</div>';
      detailHtml += '  </div>';
      detailHtml += '</div>';
    } else if (it.status === 'pending_local_staging') {
      detailHtml += '<div class="mt-1 small text-info font-weight-bold"><i class="fa fa-clock-o mr-1"></i>로컬 스테이징 대기 중...</div>';
    } else if (it.status === 'downloaded') {
      var nextAction = it.destination_type === 'local' ? '로컬 경로 이동'
        : it.destination_type === 'rclone_simple' ? 'Rclone 전송'
        : ['gdrive_rotation', 'remote_worker'].indexOf(it.destination_type) >= 0 ? 'Google Drive 업로드 큐 진입' : '이송';
      var detailColor = it.destination_type === 'rclone_simple' ? 'primary' : 'success';
      detailHtml += '<div class="mt-1 small text-' + detailColor + ' font-weight-bold"><i class="fa fa-clock-o mr-1"></i>' +
        downloaded_source_label(it) + ' · ' + nextAction + ' 대기 중...</div>';
    } else if (it.status === 'pending_upload') {
      if (it.remote_submission) {
        detailHtml += '<div class="mt-1 small text-warning">원격 전송이 계속되고 있을 수 있습니다. 기존 작업의 실제 진행 상태를 확인 중입니다.</div>';
      } else if (it.destination_type === 'rclone_simple') {
        detailHtml += '<div class="mt-1 small text-primary font-weight-bold"><i class="fa fa-clock-o mr-1"></i>Rclone 업로드 대기 중...</div>';
      } else {
        detailHtml += '<div class="mt-1 small text-primary font-weight-bold"><i class="fa fa-clock-o mr-1"></i>Google Drive 업로드 대기 중...</div>';
      }
    } else if (it.status === 'relay_transferring') {
      detailHtml += '<div class="mt-1 small text-primary font-weight-bold"><i class="fa fa-cloud-upload mr-1"></i>원격 릴레이 전송 진행 중...</div>';
    } else if (it.status === 'engine_unverified') {
      detailHtml += '<div class="mt-1 small text-warning">DB 등록 여부를 확인하지 못했습니다. 연결 복구 전까지 읽기 전용으로 표시합니다.</div>';
    } else if (it.status === 'engine_unmanaged' || it.status === 'ad_unmanaged') {
      var engLabelName = it.current_engine_name || it.feed_name || '다운로더';
      detailHtml += '<div class="mt-1 small text-muted"><i class="fa fa-cloud mr-1"></i>' + engLabelName + ' 계정 내 보관 중 (DB 미등록 잔여 항목)</div>';
    }

    if (it.engine_stale && it.status !== 'downloading') detailHtml += '<div class="small text-warning">로딩 중</div>';
    detailHtml += errorMsg;

    str += '<tr data-queue-id="' + queue_escape_html(rowKey) + '">';
    str += '  <td class="font-weight-bold">' + it.id + '</td>';
    str += '  <td>' + statusBadge + engineInfo + '</td>';
    str += '  <td class="text-left">' + detailHtml;
    str += '    <div class="queue-item-actions d-flex flex-wrap align-items-center mt-2 pt-1">';
    str += '      <span class="small text-muted text-nowrap mr-2"><i class="fa fa-clock-o mr-1"></i>' + timeStr + '</span>';
    str += '      <div class="queue-item-buttons d-flex flex-wrap justify-content-end ml-auto">';
    if (it.status === 'engine_unverified') {
      str += '<span class="small text-muted">DB 연결 확인 후 조작 가능</span>';
    } else if (it.status === 'engine_unmanaged' || it.status === 'ad_unmanaged' || String(it.id).startsWith('EXT-') || String(it.id).startsWith('AD-')) {
      str += '    <button type="button" class="btn btn-xs btn-outline-info adopt_orphan_btn" ' +
             ' data-id="' + it.id + '"' +
             ' data-task-id="' + (it.task_id || it.id) + '"' +
             ' data-hash="' + (it.hash || '') + '"' +
             ' data-engine="' + (it.current_engine_name || '') + '"' +
             ' data-title="' + it.title + '"' +
             ' data-file-name="' + (it.file_name || it.title) + '"' +
             ' data-file-size="' + (it.file_size || 0) + '"' +
             ' data-source-path="' + (it.local_path || '') + '"' +
             ' data-raw-status="' + (it.raw_status || '') + '">작업 흡수</button>';
      str += ' <button type="button" class="btn btn-xs btn-outline-danger block_orphan_btn" data-task-id="' + String(it.task_id || it.id) + '" data-engine="' + (it.current_engine_name || '') + '" data-hash="' + (it.hash || '') + '" data-title="' + (it.title || '') + '">중단·차단</button>';
    } else {
      if (['pending', 'downloading', 'pending_local_staging', 'downloaded', 'waiting_transporter', 'pending_upload', 'move_failed'].indexOf(it.status) !== -1) {
        var singleDisabled = !last_pipeline_control || last_pipeline_control.state !== 'paused';
        str += '      <button type="button" class="btn btn-sm btn-outline-primary queue_action_btn" data-action="execute_single" data-id="' + it.id + '"' + (singleDisabled ? ' disabled' : '') + ' title="전체 작업이 완전히 중단된 상태에서 이 항목만 실행합니다.">개별 실행</button>';
      }
      str += download_action_button(it, 'queue_action_btn');
      str += redownload_button(it, 'queue_action_btn');
      str += stop_transfer_button(it, 'queue_action_btn');
      str += '      <button type="button" class="btn btn-sm btn-success text-white queue_action_btn" data-action="force_complete" data-id="' + it.id + '">완료</button>';
      str += '      <button type="button" class="btn btn-sm btn-secondary text-white queue_action_btn" data-action="force_fail" data-id="' + it.id + '">실패</button>';
      str += '      <button type="button" class="btn btn-sm btn-danger text-white queue_action_btn" data-action="delete" data-id="' + it.id + '">삭제</button>';
      str += '      <button type="button" class="btn btn-sm btn-outline-danger queue_action_btn" data-action="block" data-id="' + it.id + '">중단·차단</button>';
    }
    str += '      </div>';
    str += '    </div>';
    str += '  </td>';
    str += '</tr>';
    var rendered = $(str)[0], existing = currentRows[rowKey];
    if (existing) {
      existing.innerHTML = rendered.innerHTML;
      ordered.push(existing);
    } else ordered.push(rendered);
  }
  tbody.children('tr:not([data-queue-id])').remove();
  Object.keys(currentRows).forEach(function (key) { if (!renderedIds[key]) currentRows[key].remove(); });
  var newOrder = list.map(function (item) { return item.row_key || ('db:' + item.id); });
  if (JSON.stringify(oldOrder) !== JSON.stringify(newOrder)) {
    // 제자리에 있는 행은 그대로 두고 새 행이나 순서가 바뀐 행만 이동한다.
    var anchor = tbody[0].firstElementChild;
    ordered.forEach(function (row) {
      if (row === anchor) anchor = anchor.nextElementSibling;
      else tbody[0].insertBefore(row, anchor);
    });
  }
  render_queue_rows.signatures = signatures;
  if (focusedKey && focusedAction && document.activeElement !== focus) {
    var target = ordered.find(function (row) { return row.getAttribute('data-queue-id') === focusedKey; });
    if (target) {
      var button = Array.from(target.querySelectorAll('[data-action]')).find(function (el) { return el.getAttribute('data-action') === focusedAction; });
      if (button) button.focus({preventScroll: true});
    }
  }
}

$('#queue_refresh_btn').click(function (e) {
  e.preventDefault();
  if (!queue_page_closed && feeder_dashboard) feeder_dashboard.refresh(false, true);
});

function redownload_button(item, actionClass) {
  return '<button type="button" class="btn btn-sm btn-outline-warning ' + actionClass + '" data-action="redownload" data-id="' +
    queue_escape_html(item.id) + '">다시 받기</button>';
}

function download_action_button(item, actionClass) {
  var role = item.download_action;
  if (role !== 'initialize' && role !== 'resume') return '';
  var label = role === 'initialize' ? '초기화' : '전송 재개';
  var title = role === 'initialize' ? '기존 소유 엔진의 작업·다운로드 결과 정리 후 새 시도를 준비합니다.' : '기존 전송 체크포인트에서 재개합니다.';
  return '<button type="button" class="btn btn-sm btn-warning text-dark font-weight-bold ' + actionClass +
    '" data-action="retry" data-role="' + role + '" data-id="' + queue_escape_html(item.id) + '" title="' + title + '">' + label + '</button>';
}
function stop_transfer_button(item, actionClass) {
  if (item.status === 'relay_transferring' || item.status === 'blocked' || item.status === 'cancelled' || item.status === 'completed') return '';
  if (!item.remote_submission && ['uploading', 'local_staging'].indexOf(item.status) === -1 &&
      !(item.status === 'downloaded' && item.destination_type === 'rclone_simple' && item.transfer_active) &&
      !(item.status === 'failed' && (item.error_message || '').indexOf('사용자 전송 중단 요청') === 0 && item.transfer_active)) return '';
  return '<button type="button" class="btn btn-sm btn-outline-warning ' + actionClass +
    '" data-action="stop_transfer" data-id="' + item.id + '">전송 중단</button>';
}

function confirm_stop_transfer() {
  return confirm('전송 프로세스만 중단하며 콘텐츠·원본·임시 파일은 삭제하지 않습니다. 다른 작업은 계속됩니다.');
}

$(document).on('click', '.queue_action_btn', function (e) {
  e.preventDefault();
  var generation = queue_page_generation;
  var act = $(this).data('action');
  var id = $(this).data('id');
  if (act === 'redownload') {
    var item = cached_download_list.find(function (row) { return row.row_key === 'db:' + id; });
    if (item) open_download_retry_modal(item, act);
    return;
  }
  var targetRow = $(this).closest('tr');
  var actionButton = $(this);
  if (act === 'retry' && actionButton.data('role') === 'initialize' &&
      !confirm('기존 소유 엔진의 해당 작업·다운로드 결과 파일 삭제를 시도하고 초기화하시겠습니까?\n삭제 실패는 안내하며 다음 등록을 막지 않습니다. 작업 중단 상태는 유지됩니다.')) return;
  if (act === 'stop_transfer' && (actionButton.prop('disabled') || !confirm_stop_transfer())) return;
  if (act === 'stop_transfer') actionButton.prop('disabled', true);

  if (act === 'block' && !confirm('전송을 즉시 중단하고 이 콘텐츠를 차단하시겠습니까?\n로컬 스테이징과 원격 임시 업로드 파일도 삭제합니다.')) return;
  if (act === 'execute_single') $('.queue_action_btn[data-action="execute_single"]').prop('disabled', true);

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/item_action',
    type: 'POST',
    data: { action: act, id: id },
    dataType: 'json',
    complete: function () { if (act === 'stop_transfer') actionButton.prop('disabled', false); },
    success: function (data) {
      if (queue_page_closed || generation !== queue_page_generation) return;
      if (data.ret === 'success') {
        if (data.control) render_pipeline_control(data.control);
        notify(data.msg || '작업이 처리되었습니다.', data.warning ? 'warning' : 'info');
        request_active_queue();
      } else {
        notify(data.msg || '실패', 'warning');
        if (act === 'stop_transfer') request_active_queue();
        if (act === 'execute_single') refresh_pipeline_control();
      }
    },
    error: function () {
      if (queue_page_closed || generation !== queue_page_generation) return;
      notify('작업 요청 결과를 확인하지 못했습니다. 상태를 다시 확인하세요.', 'warning');
      if (act === 'execute_single') refresh_pipeline_control();
    }
  });
});

// 미등록 고아 작업 흡수 모달 열기 (1순위 엔진 일치 프로필만 필터링)
$(document).on('click', '.adopt_orphan_btn', function (e) {
  e.preventDefault();
  var btn = $(this);
  request_engine_sync_preview('adopt_orphan_preview',
    {engine_name: btn.data('engine'), task_id: String(btn.data('task-id')), hash: btn.data('hash')},
    function () { open_orphan_profile(btn); });
});
function open_orphan_profile(btn) {
  var targetEngine = (btn.data('engine') || '').trim();
  var title = btn.data('title');
  var fsize = parseInt(btn.data('file-size')) || 0;

  $('#modal_adopt_task_id').val(btn.data('task-id'));
  $('#modal_adopt_hash').val(btn.data('hash'));
  $('#modal_adopt_engine').val(targetEngine);
  $('#modal_adopt_file_name').val(btn.data('file-name'));
  $('#modal_adopt_file_size').val(fsize);
  $('#modal_adopt_source_path').val(btn.data('source-path'));
  $('#modal_adopt_raw_status').val(btn.data('raw-status'));

  $('#modal_adopt_title').text(title);
  $('#modal_adopt_engine_display').text(targetEngine);
  $('#modal_adopt_size_display').text(format_bytes(fsize));

  var pSelect = $('#modal_adopt_profile_select');
  pSelect.empty();

  var matchingCount = 0;
  if (cached_download_profiles && cached_download_profiles.length > 0) {
    for (var i = 0; i < cached_download_profiles.length; i++) {
      var p = cached_download_profiles[i];
      // 1순위 엔진이 대상 엔진과 일치하는 프로필만 선택지로 추가
      if (p.priority_chain && p.priority_chain.length > 0 && p.priority_chain[0].toLowerCase() === targetEngine.toLowerCase()) {
        pSelect.append('<option value="' + p.name + '">' + p.name + ' (목적지: ' + '엔진별 설정' + ')</option>');
        matchingCount++;
      }
    }
  }

  if (matchingCount === 0) {
    pSelect.append('<option value="">-- 1순위가 [' + targetEngine + ']인 프로필 없음 --</option>');
    $('#btn_confirm_adopt_orphan').prop('disabled', true);
  } else {
    $('#btn_confirm_adopt_orphan').prop('disabled', false);
  }

  $('#adopt_orphan_modal').modal('show');
}

var ad_reabsorb_candidates = [];
var engine_sync = {generation:0, request:null, timer:null, submitting:false, reading:false, applying:false, ready:false, open:false};
function update_engine_sync_controls() {
  var busy = engine_sync.submitting || engine_sync.reading || engine_sync.applying;
  var selected = $('.ad-reabsorb-choice:checked').length;
  $('.ad-reabsorb-choice').prop('disabled', busy || !engine_sync.ready);
  $('#ad_reabsorb_all_btn, #ad_reabsorb_none_btn, #ad_reabsorb_safe_btn').prop('disabled', busy || !engine_sync.ready || !ad_reabsorb_candidates.length);
  $('#ad_reabsorb_apply_btn').prop('disabled', busy || !engine_sync.ready || !selected);
  $('#engine_sync_preview_btn').prop('disabled', busy);
  $('#engine_sync_select').prop('disabled', engine_sync.submitting || engine_sync.applying);
  $('#engine_sync_selected_count').text('선택 ' + selected + '건');
  $('#ad_reabsorb_rows').attr('aria-busy', busy ? 'true' : 'false');
}
function engine_sync_loading(loading, message) {
  if (message) $('#engine_sync_loading_text').text(message);
  $('#engine_sync_loading').toggle(loading).attr('aria-hidden', loading ? 'false' : 'true');
  update_engine_sync_controls();
}
function reset_engine_sync_preview(message) {
  engine_sync.generation++;
  clearTimeout(engine_sync.timer);
  if (engine_sync.request) engine_sync.request.abort();
  engine_sync.request = null;
  engine_sync.reading = false; engine_sync.applying = false; engine_sync.ready = false;
  ad_reabsorb_candidates = [];
  $('#ad_reabsorb_rows').empty();
  $('#ad_reabsorb_result').text(message || '대상 엔진을 선택하고 미리보기 조회를 눌러주세요.');
  $('#engine_sync_progress, #engine_sync_summary').toggle(false);
  engine_sync_loading(false);
}
function engine_sync_post(command, data, success, error) {
  return $.ajax({url:'/' + package_name + '/ajax/' + sub + '/' + command,
    type:'POST', dataType:'json', global:false, data:data, success:success, error:error});
}
function show_engine_sync_job(job) {
  var stages = {queued:'실행 대기', remote:'원격 엔진 목록 조회', db:'DB 읽기 및 인덱스 준비',
    paths:'소스 경로 인덱스 준비', candidates:'미리보기 후보 판정', apply:'선택 항목 적용', delete_scan:'삭제 묶음 원격 목록 재확인'};
  var states = {queued:'대기', running:'실행 중', completed:'완료', partial:'부분 완료', failed:'실패'};
  var details = job.details || {}, stage = stages[job.stage] || job.stage;
  var counted = typeof job.total === 'number', total = counted ? job.total : 0;
  var outcome = job.result || details;
  $('#engine_sync_loading_text').text(states[job.state] + ' · ' + stage +
    (details.engine ? ' · ' + details.engine + (details.task_id ? '/' + details.task_id : '') : '') +
    (counted ? ' · ' + job.current + '/' + total : '') + (job.waiting ? ' · 응답 대기 중' : ''));
  var bar = $('#engine_sync_progress').toggle(counted || !!job.waiting);
  if (counted && !job.waiting) bar.attr('max', total || 1).attr('value', total ? job.current : 1);
  else bar.removeAttr('value');
  var counts = '';
  if (job.stage === 'candidates') counts = '연결 ' + (details.merge || 0) + ' · 수동 연결 ' + (details.manual_merge || 0) +
    ' · 삭제 ' + (details.delete || 0) + ' · 스킵 ' + (details.skip || 0);
  if (job.mode === 'apply' && outcome.success_count !== undefined) counts = '성공 ' + outcome.success_count +
    ' · 실패 ' + outcome.failed_count + ' · 스킵 ' + outcome.skip_count;
  $('#engine_sync_summary').text((counts ? counts + ' · ' : '') + '작업 ID ' + job.job_id +
    ' · 갱신 ' + new Date(job.updated_at * 1000).toLocaleTimeString()).toggle(true);
}
function poll_engine_sync(jobId, generation, restore) {
  function retry() {
    engine_sync.timer = setTimeout(function () { poll_engine_sync(jobId, generation, restore); }, 2000);
  }
  if (!engine_sync.open || generation !== engine_sync.generation) return;
  engine_sync.request = engine_sync_post('engine_sync_status', jobId ? {job_id:jobId} : {}, function (data) {
    if (!engine_sync.open || generation !== engine_sync.generation) return;
    engine_sync.request = null;
    if (data.ret !== 'success') { retry(); return; }
    if (!data.job && jobId) { poll_engine_sync(null, generation, restore); return; }
    receive_engine_sync_job(data.job, generation, restore);
  }, function () {
    if (!engine_sync.open || generation !== engine_sync.generation) return;
    $('#ad_reabsorb_result').text('진행 상태 연결을 다시 확인 중입니다.');
    retry();
  });
}
function receive_engine_sync_job(job, generation, restore) {
  var active = job && (job.state === 'queued' || job.state === 'running');
  engine_sync.reading = !!active;
  engine_sync.applying = !!(active && job.mode === 'apply');
  engine_sync_loading(!!job);
  if (!job) return;
  if (restore) $('#engine_sync_select').val(job.engine_name || '');
  show_engine_sync_job(job);
  if (active) {
    $('#ad_reabsorb_result').text((job.details || {}).last_error || '');
    engine_sync.timer = setTimeout(function () { poll_engine_sync(job.job_id, generation, false); }, 2000);
    return;
  }
  if ((job.engine_name || '') !== ($('#engine_sync_select').val() || '')) return;
  var data = job.result || {};
  if (job.mode === 'preview' && data.ret === 'success') show_ad_reabsorb_preview(data);
  else if (job.mode === 'apply' && data.results) {
    $('#ad_reabsorb_result').text((job.message ? job.message + '\n' : '') +
      '성공 ' + data.success_count + ' / 실패 ' + data.failed_count + ' / 스킵 ' + data.skip_count +
      ' / 충돌 ' + data.conflict_count + '\n' + data.results.map(function (row) {
        return row.engine_name + '/' + row.task_id + ': ' + row.reason;
      }).join('\n'));
    request_active_queue();
  } else $('#ad_reabsorb_result').text(job.message || '작업 결과를 확인하지 못했습니다.');
}
function start_engine_sync(command, data) {
  if (engine_sync.submitting || engine_sync.reading || engine_sync.applying) return;
  reset_engine_sync_preview('');
  var generation = engine_sync.generation;
  engine_sync.submitting = true;
  engine_sync.applying = command === 'engine_sync_apply';
  engine_sync_loading(true, '작업 접수 중…');
  engine_sync_post(command, data, function (result) {
    engine_sync.submitting = false;
    if (!engine_sync.open) return;
    if (generation !== engine_sync.generation) {
      poll_engine_sync(null, engine_sync.generation, true);
      return;
    }
    if (result.ret === 'success' && result.job) receive_engine_sync_job(result.job, generation, false);
    else {
      engine_sync.applying = false;
      $('#ad_reabsorb_result').text(result.msg || '작업 접수 실패');
      engine_sync_loading(false);
    }
  }, function () {
    engine_sync.submitting = false;
    if (!engine_sync.open) return;
    engine_sync.reading = true;
    $('#ad_reabsorb_result').text('작업 접수 결과를 확인 중입니다.');
    poll_engine_sync(null, engine_sync.generation, generation !== engine_sync.generation);
  });
}
function request_engine_sync_preview(command, data, onNew) {
  if (engine_sync.submitting || engine_sync.applying) return;
  reset_engine_sync_preview();
  var generation = engine_sync.generation;
  engine_sync.open = true;
  engine_sync.reading = true;
  $('#ad_reabsorb_modal').modal('show');
  engine_sync_loading(true, '미리보기 조회 중…');
  engine_sync.request = engine_sync_post(command, data, function (result) {
    if (generation !== engine_sync.generation) return;
    engine_sync.request = null;
    engine_sync.reading = false;
    engine_sync_loading(false);
    if (result.ret === 'new' && onNew) { $('#ad_reabsorb_modal').modal('hide'); onNew(); }
    else if (result.ret === 'success') show_ad_reabsorb_preview(result);
    else $('#ad_reabsorb_result').text(result.msg || '미리보기 조회 실패 · 다시 조회해주세요.');
  }, function () {
    if (generation !== engine_sync.generation) return;
    engine_sync.reading = false;
    engine_sync_loading(false);
    $('#ad_reabsorb_result').text('미리보기 조회 실패 · 다시 조회해주세요.');
  });
}
function show_ad_reabsorb_preview(data) {
  engine_sync.open = true;
  ad_reabsorb_candidates = data.candidates || [];
  engine_sync.ready = true;
  $('#engine_sync_select').val(data.engine_name || '');
  var table = $('<table class="table table-sm"><thead><tr><th>선택</th><th>작업 정보</th></tr></thead></table>');
  var body = $('<tbody>');
  var selectableCount = 0;
  ad_reabsorb_candidates.forEach(function (candidate, index) {
    var row = $('<tr>');
    var choice = $('<td>');
    if (['merge', 'manual_merge', 'delete'].indexOf(candidate.action) >= 0) {
      choice.append($('<input type="checkbox" class="ad-reabsorb-choice">').val(index)
        .prop('checked', candidate.action === 'merge'));
      selectableCount++;
    }
    row.append(choice);
    var info = $('<td class="engine-sync-info">');
    info.append($('<div>').text((candidate.item_id ? '#' + candidate.item_id + ' ' : '') + (candidate.title || candidate.filename || '') +
      ' · ' + candidate.engine_name + '/' + candidate.task_id));
    info.append($('<div class="small text-muted mt-1">').text(candidate.reason));
    var status = [];
    if (candidate.status) status.push('DB 상태 ' + candidate.status + ' · 현재 엔진 ' + (candidate.current_engine_name || '미배정'));
    if (candidate.remote_status) status.push('원격 상태 ' + candidate.remote_status);
    if (status.length) info.append($('<div class="small text-muted">').text(status.join(' · ')));
    if (candidate.error_message) info.append($('<div class="small text-muted">').text('DB 오류 ' + candidate.error_message));
    row.append(info); body.append(row);
  });
  var rows = $('#ad_reabsorb_rows').empty();
  var total = ad_reabsorb_candidates.length;
  if (total) rows.append(table.append(body));
  else rows.text('조회된 항목이 없습니다.');
  $('#ad_reabsorb_result').text('조회 ' + total + '건 / 선택 가능 ' + selectableCount + '건 / 조회 전용 ' +
    (total - selectableCount) + '건 · 삭제 후보는 별도 확인이 필요합니다.');
  update_engine_sync_controls(); $('#ad_reabsorb_modal').modal('show');
}
$(document).on('click', '#ad_reabsorb_preview_btn', function () {
  reset_engine_sync_preview();
  engine_sync.open = true;
  $('#ad_reabsorb_modal').modal('show');
  if (!engine_sync.submitting) {
    engine_sync.reading = true;
    engine_sync_loading(true, '최근 동기화 작업 확인 중…');
    poll_engine_sync(null, engine_sync.generation, true);
  }
});
$(document).on('click', '#engine_sync_preview_btn', function () {
  start_engine_sync('engine_sync_preview', {engine_name: $('#engine_sync_select').val() || ''});
});
$(document).on('change', '#engine_sync_select', function () {
  reset_engine_sync_preview('선택한 엔진의 미리보기를 조회해주세요.');
});
$(document).on('hide.bs.modal', '#ad_reabsorb_modal', function () {
  engine_sync.open = false;
  reset_engine_sync_preview();
});
$(document).on('change', '.ad-reabsorb-choice', update_engine_sync_controls);
$(document).on('click', '#ad_reabsorb_all_btn', function () {
  $('.ad-reabsorb-choice').prop('checked', true); update_engine_sync_controls();
});
$(document).on('click', '#ad_reabsorb_none_btn', function () {
  $('.ad-reabsorb-choice').prop('checked', false); update_engine_sync_controls();
});
$(document).on('click', '#ad_reabsorb_safe_btn', function () {
  $('.ad-reabsorb-choice').each(function () { $(this).prop('checked', ad_reabsorb_candidates[Number($(this).val())].action === 'merge'); });
  update_engine_sync_controls();
});
$(document).on('click', '#ad_reabsorb_apply_btn', function () {
  if (engine_sync.applying || engine_sync.reading || !engine_sync.ready) return;
  var selected = [];
  $('.ad-reabsorb-choice:checked').each(function () {
    selected.push(Object.assign({}, ad_reabsorb_candidates[Number($(this).val())], {manual_confirm: true}));
  });
  if (!selected.length) { notify('실행할 항목을 선택하세요.', 'warning'); return; }
  var deletes = selected.filter(function (c) { return c.action === 'delete'; });
  var message = '기존 행 연결 ' + (selected.length - deletes.length) + '건, 원격 잔여 작업·원본 삭제 ' + deletes.length + '건을 실행할까요?';
  if (deletes.length) message += '\n삭제 대상: ' + deletes.map(function (c) { return c.engine_name + '/' + c.task_id; }).join(', ');
  var manual = selected.filter(function (c) { return c.action === 'manual_merge'; });
  if (manual.length) message += '\n수동 연결 대상: ' + manual.map(function (c) { return c.engine_name + '/' + c.task_id; }).join(', ');
  if (!window.confirm(message)) return;
  start_engine_sync('engine_sync_apply', {selected: JSON.stringify(selected),
    confirm_delete: deletes.length ? 'true' : 'false', engine_name: $('#engine_sync_select').val() || ''});
});

// 고아 작업 큐 흡수 실행 확인
$(document).on('click', '#btn_confirm_adopt_orphan', function (e) {
  e.preventDefault();
  var profileName = $('#modal_adopt_profile_select').val();
  if (!profileName) {
    notify('적용할 프로필을 선택하세요.', 'warning');
    return;
  }

  notify('작업 큐 흡수 요청 중...', 'info');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/adopt_orphan',
    type: 'POST',
    data: {
      task_id: $('#modal_adopt_task_id').val(),
      hash: $('#modal_adopt_hash').val(),
      engine_name: $('#modal_adopt_engine').val(),
      title: $('#modal_adopt_title').text(),
      file_name: $('#modal_adopt_file_name').val(),
      file_size: $('#modal_adopt_file_size').val(),
      source_path: $('#modal_adopt_source_path').val(),
      raw_status: $('#modal_adopt_raw_status').val(),
      profile_name: profileName
    },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'preview') {
        $('#adopt_orphan_modal').modal('hide'); show_ad_reabsorb_preview(data);
      } else if (data.ret === 'success') {
        notify(data.msg || '작업이 큐에 성공적으로 등록되었습니다.', 'success');
        $('#adopt_orphan_modal').modal('hide');
        request_active_queue();
      } else {
        notify(data.msg || '작업 흡수 실패', 'warning');
      }
    }
  });
});

// -----------------------------------------------------------------------------
// [DOWNLOAD: LIST 이력 화면 로직]
// -----------------------------------------------------------------------------
var retry_profiles_generation = 0;
function load_retry_profiles(onSuccess, onError) {
  var generation = ++retry_profiles_generation;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/load_profiles',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      if (generation !== retry_profiles_generation) return;
      cached_download_profiles = data.profiles || [];
      current_downloaders = data.downloaders || current_downloaders;
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (onSuccess) onSuccess(cached_download_profiles);
    },
    error: function () {
      if (generation === retry_profiles_generation && onError) onError();
    }
  });
}

var batch_link_profiles = [];
var batch_link_profiles_loading = false;
var batch_link_submitting = false;
var batch_link_config_ready = false;
var batch_link_chain = [];
var batch_link_schemas = [];

function batch_link_field_options() {
  return {container: '#batch_link_dynamic_dest_fields', fieldPrefix: 'batch_link_dest_field_', radioPrefix: 'batch_link_dest_', schemas: batch_link_schemas};
}

function render_batch_link_chain() {
  var rows = batch_link_chain.map(function (engine, index) {
    var disabled = batch_link_submitting ? ' disabled' : '';
    return '<tr><td class="text-nowrap">' + (index + 1) + '순위</td><td style="word-break: break-all;">' + queue_escape_html(engine) +
      '</td><td><div class="btn-group btn-group-sm"><button type="button" class="btn btn-secondary batch-link-move" data-index="' + index + '" data-dir="up"' + (index === 0 ? ' disabled' : disabled) + '>▲</button>' +
      '<button type="button" class="btn btn-secondary batch-link-move" data-index="' + index + '" data-dir="down"' + (index === batch_link_chain.length - 1 ? ' disabled' : disabled) + '>▼</button>' +
      '<button type="button" class="btn btn-danger batch-link-remove" data-index="' + index + '"' + disabled + '>제외</button></div></td></tr>';
  });
  $('#batch_link_chain_tbody').html(rows.join('') || '<tr><td colspan="3" class="text-muted">엔진을 1개 이상 추가해주세요.</td></tr>');
  update_batch_link_preview();
}

function update_batch_link_preview() {
  var name = $('#batch_link_profile').val();
  var profile = batch_link_profiles.find(function (item) { return item.name === name; });
  var lines = [];
  var destType = $('#batch_link_dest_type').val() || '';
  if (batch_link_config_ready) {
    lines.push('우선순위 체인: ' + (batch_link_chain.join(' → ') || '미설정'));
    lines.push('프로필 상위 폴더: ' + ui_profile_folder(profile || {}));
    batch_link_chain.forEach(function (engine) {
      if (destType) { lines.push(engine + ': ' + destType + ' · 아래 세부 설정 적용'); return; }
      var destination = ui_profile_destination(profile || {}, engine);
      var paths = remote_destination_type(destination.type)
        ? destination.upload_path + ' → ' + destination.complete_path
        : (destination.complete_path || destination.target_folder || '엔진 기본 경로');
      lines.push(engine + ': ' + (destination.type || '미설정') + ' · ' + (destination._path_error || paths));
    });
  }
  $('#batch_link_preview').text(lines.join('\n'));
  var count = ($('#batch_link_text').val() || '').split(/\r?\n/).filter(function (line) { return line.trim(); }).length;
  $('#batch_link_submit_btn').prop('disabled', !batch_link_config_ready || batch_link_profiles_loading || batch_link_submitting || !batch_link_chain.length || (!!name && !profile) || !count)
    .text(count > 1 ? '링크 ' + count + '개 등록' : '링크 등록');
}

$(document).on('click', '#batch_link_open_btn', function () {
  if (!$('#download_list_tbody').length || batch_link_submitting || batch_link_profiles_loading) return;
  batch_link_profiles_loading = true;
  batch_link_config_ready = false;
  batch_link_profiles = [];
  batch_link_chain = [];
  batch_link_schemas = [];
  $('#batch_link_profile').html('<option value="">직접 설정 (커스텀)</option>').val('').prop('disabled', true);
  $('#batch_link_engine').empty();
  $('#batch_link_dest_type').html('<option value="">프로필/현재 엔진 목적지 자동 상속</option>').val('');
  render_direct_dynamic_dest_fields('', {}, batch_link_field_options());
  render_batch_link_chain();
  $('#batch_link_result').text('최신 다운로드 프로필을 불러옵니다…');
  update_batch_link_preview();
  $('#batch_link_modal').modal('show');
  $.ajax({url: '/' + package_name + '/ajax/' + sub + '/load_profiles', type: 'POST', dataType: 'json', timeout: 10000,
    success: function (data) {
      batch_link_profiles = Array.isArray(data.profiles) ? data.profiles : [];
      batch_link_schemas = data.transporter_schemas || [];
      current_downloaders = data.downloaders || current_downloaders;
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      batch_link_profiles.forEach(function (profile) {
        $('#batch_link_profile').append('<option value="' + queue_escape_html(profile.name) + '">' + queue_escape_html(profile.name) + '</option>');
      });
      current_downloaders.forEach(function (engine) {
        $('#batch_link_engine').append('<option value="' + queue_escape_html(engine.name) + '">' + queue_escape_html(engine.name) + '</option>');
      });
      batch_link_schemas.forEach(function (schema) {
        $('#batch_link_dest_type').append('<option value="' + queue_escape_html(schema.transporter_id) + '">' + queue_escape_html(schema.transporter_name || schema.transporter_id) + '</option>');
      });
      batch_link_config_ready = true;
      $('#batch_link_result').text('프리셋을 선택하거나 엔진 체인과 목적지를 직접 설정해주세요.');
    },
    error: function () { $('#batch_link_result').text('프로필을 불러오지 못했습니다. 모달을 다시 열어 재시도해주세요.'); },
    complete: function () {
      batch_link_profiles_loading = false;
      $('#batch_link_profile').prop('disabled', false);
      update_batch_link_preview();
    }
  });
});

$(document).on('change', '#batch_link_profile', function () {
  if (batch_link_submitting || batch_link_profiles_loading) return;
  var profile = batch_link_profiles.find(function (item) { return item.name === $('#batch_link_profile').val(); });
  if (profile) {
    batch_link_chain = (profile.priority_chain || []).slice();
    $('#batch_link_dest_type').val('');
    render_direct_dynamic_dest_fields('', {}, batch_link_field_options());
  }
  render_batch_link_chain();
});
$(document).on('input', '#batch_link_text', update_batch_link_preview);
$(document).on('change', '#batch_link_dest_type', function () {
  if (batch_link_submitting) return;
  render_direct_dynamic_dest_fields($(this).val(), {}, batch_link_field_options());
  update_batch_link_preview();
});
$(document).on('click', '#batch_link_add_engine', function () {
  if (batch_link_submitting || !batch_link_config_ready) return;
  var engine = $('#batch_link_engine').val();
  if (!engine || batch_link_chain.indexOf(engine) !== -1) return;
  batch_link_chain.push(engine);
  render_batch_link_chain();
});
$(document).on('click', '.batch-link-move, .batch-link-remove', function () {
  if (batch_link_submitting) return;
  var index = Number($(this).data('index'));
  if (!Number.isInteger(index) || index < 0 || index >= batch_link_chain.length) return;
  if ($(this).data('dir') == null) batch_link_chain.splice(index, 1);
  else {
    var next = index + ($(this).data('dir') === 'up' ? -1 : 1);
    if (next >= 0 && next < batch_link_chain.length) {
      var engine = batch_link_chain[index]; batch_link_chain[index] = batch_link_chain[next]; batch_link_chain[next] = engine;
    }
  }
  render_batch_link_chain();
});

$(document).on('click', '#batch_link_submit_btn', function () {
  var name = $('#batch_link_profile').val();
  if (batch_link_submitting || batch_link_profiles_loading || !batch_link_config_ready || !batch_link_chain.length ||
      (name && !batch_link_profiles.some(function (profile) { return profile.name === name; }))) return;
  var text = $('#batch_link_text').val() || '';
  if (!text.trim()) return;
  batch_link_submitting = true;
  var destType = $('#batch_link_dest_type').val() || '';
  var destConfig = destType ? collect_direct_destination_fields(destType, batch_link_field_options()) : null;
  var refreshList = capture_download_list_action_refresh();
  $('#batch_link_modal :input, #batch_link_open_btn').prop('disabled', true);
  $('#batch_link_result').text('링크를 다운로드 대기열에 등록합니다…');
  $.ajax({url: '/' + package_name + '/ajax/' + sub + '/direct_add_batch', type: 'POST', dataType: 'json', timeout: 120000,
    data: {profile_name: name, links_text: text, priority_chain: JSON.stringify(batch_link_chain), destination_type: destType,
      destination_config: destType ? JSON.stringify(destConfig) : ''},
    success: function (data) {
      if (data.ret !== 'success' || !data.counts) { $('#batch_link_result').text(data.msg || '등록 결과를 확인하지 못했습니다.'); return; }
      var labels = {added: '추가', duplicate: '중복', blocked: '차단', invalid: '형식 오류', unsupported: '프로토콜 미지원', failed: '실패'};
      var summary = ['전체 ' + (Number(data.total) || 0) + '건'];
      Object.keys(labels).forEach(function (key) { summary.push(labels[key] + ' ' + (Number(data.counts[key]) || 0) + '건'); });
      var results = (data.results || []).map(function (row) { return row.line + '행 · ' + (labels[row.status] || '실패') + ' · ' + row.message; });
      $('#batch_link_result').text(data.total === 1 ? results[0] : summary.join(' · ') + '\n' + results.join('\n'));
      if (data.counts.added > 0) refreshList();
    },
    error: function () { $('#batch_link_result').text('등록 결과를 확인하지 못했습니다. 입력은 유지됩니다. 재시도 전 목록에서 등록 여부를 확인해주세요.'); },
    complete: function () {
      batch_link_submitting = false;
      $('#batch_link_modal :input, #batch_link_open_btn').prop('disabled', false);
      render_batch_link_chain();
    }
  });
});

var download_list_empty_row = '<tr data-download-empty><td colspan="3" class="py-4 text-muted">검색 조건에 일치하는 다운로드 이력이 없습니다.</td></tr>';

function download_list_row_html(it) {
  var str = '';
  var statusBadge = '';
  if (it.status === 'completed') statusBadge = it.duplicate_of ? '<span class="badge badge-warning">중복 · 전송 생략</span>' : '<span class="badge badge-success">최종 완료</span>';
  else if (it.status === 'downloading') statusBadge = '<span class="badge badge-primary">다운로드</span>';
  else if (it.status === 'pending') statusBadge = '<span class="badge badge-warning">대기 (Pending)</span>';
  else if (it.status === 'cancelled') statusBadge = '<span class="badge badge-secondary">삭제/취소</span>';
  else if (it.status === 'pending_local_staging' || it.status === 'local_staging') statusBadge = '<span class="badge badge-info">로컬 스테이징</span>';
  else if (it.status === 'pending_relay') statusBadge = '<span class="badge badge-warning">원격 릴레이 대기</span>';
  else if (it.status === 'relay_transferring') statusBadge = '<span class="badge badge-primary">원격 릴레이 전송 중</span>';
  else if (it.status === 'downloaded') statusBadge = '<span class="badge badge-success">' + downloaded_source_label(it) + ' · 이송 대기</span>';
  else if (it.status === 'pending_upload') statusBadge = '<span class="badge badge-warning">' + pending_upload_label(it) + '</span>';
  else if (it.status === 'uploading') statusBadge = '<span class="badge badge-primary">업로드 중</span>';
  else if (it.status === 'waiting_transporter') statusBadge = '<span class="badge badge-warning">이송 설정 복구 대기</span>';
  else if (it.status === 'move_failed') statusBadge = it.successful ? '<span class="badge badge-success">소스 없음 · 성공 종료 (move_failed)</span>' : '<span class="badge badge-warning">이동 실패</span>';
  else if (it.status === 'failed') statusBadge = '<span class="badge badge-danger">실패</span>';
  else if (it.status === 'blocked') statusBadge = '<span class="badge badge-danger">차단</span>';
  else statusBadge = '<span class="badge badge-secondary">' + it.status + '</span>';

  var engineInfo = it.current_engine_name ? '<br><small class="text-muted">엔진: ' + it.current_engine_name + '</small>' : '';
  var waitingNotice = (it.status === 'pending' && /현재 엔진 재연결 대기|접수 여부 불명/.test(it.error_message || '')) ||
    (it.status === 'downloading' && (it.error_message || '').indexOf('PikPak 다운로드 완료 · 파일 경로 확인 대기:') === 0);
  var errorMsg = it.error_message ? '<div class="mt-1 small ' + (it.status === 'pending_upload' || it.duplicate_of || waitingNotice ? 'text-warning' : 'text-danger') + ' font-weight-bold" style="white-space: pre-wrap; word-break: break-all;"><i class="fa fa-exclamation-triangle mr-1"></i>' + queue_escape_html(it.error_message) + '</div>' : '';
  var completed = it.status === 'completed';
  var addedTime = queue_escape_html(it.created_time || '—');
  var statusTime = queue_escape_html((completed ? it.completed_time : it.updated_time) || '—');
  var pathDisplay = it.local_path ? '<code style="white-space: pre-wrap;">' + queue_escape_html(it.local_path) + '</code>' : '<span class="text-muted">-</span>';

  var detailHtml = '';

  // 1행: 피드명 + 제목
  detailHtml += '<div class="mb-1" style="word-break: break-all;">';
  detailHtml += '  <span class="badge badge-dark mr-1">' + (it.feed_name || 'Feed') + '</span>';
  detailHtml += '  <strong style="font-size: 0.95rem;">' + it.title + '</strong>';
  detailHtml += '</div>';

  // 2행: 파일명 (용량) + 저장 경로
  var fsizeText = it.file_size ? ' (' + format_bytes(it.file_size) + ')' : '';
  var nameAndSize = it.file_name
    ? '<span class="font-weight-bold text-info mr-2"><i class="fa fa-folder-open-o mr-1"></i>' + it.file_name + fsizeText + '</span>'
    : (fsizeText ? '<span class="badge badge-secondary mr-2"><i class="fa fa-database mr-1"></i>' + format_bytes(it.file_size) + '</span>' : '');

  detailHtml += '<div class="queue-file-location small text-muted d-flex align-items-center flex-wrap" style="line-height: 1.5;">';
  detailHtml += '  <div class="d-inline-flex align-items-center flex-wrap mr-2">';
  detailHtml +=      nameAndSize;
  detailHtml += '    <span class="mr-2"><i class="fa fa-hdd-o mr-1"></i>' + pathDisplay + '</span>';
  detailHtml += '  </div>';
  detailHtml += '</div>';

  detailHtml += errorMsg;

  str += '  <td class="font-weight-bold">' + it.id + '</td>';
  str += '  <td>' + statusBadge + engineInfo + '</td>';
  str += '  <td class="text-left">' + detailHtml;
  str += '    <div class="queue-item-actions d-flex flex-wrap align-items-center mt-2 pt-1">';
  str += '      <span class="small text-muted mr-2">';
  str += '<span class="d-inline-block text-nowrap"><i class="fa fa-clock-o mr-1"></i>추가: ' + addedTime + '</span> ';
  str += '<span class="d-inline-block text-nowrap">· ' + (completed ? '완료: ' : '갱신: ') + statusTime + '</span></span>';
  str += '      <div class="queue-item-buttons d-flex flex-wrap justify-content-end ml-auto">';
  if (it.status !== 'blocked') {
    str += download_action_button(it, 'btn_list_action');
    str += '      <button type="button" class="btn btn-sm btn-success text-white btn_list_action" data-action="force_complete" data-id="' + it.id + '">완료</button>';
    str += '      <button type="button" class="btn btn-sm btn-secondary text-white btn_list_action" data-action="force_fail" data-id="' + it.id + '">실패</button>';
  }
  str += redownload_button(it, 'btn_list_action');
  str += stop_transfer_button(it, 'btn_list_action');
  str += '      <button type="button" class="btn btn-sm btn-danger text-white btn_list_action" data-action="delete" data-id="' + it.id + '">삭제</button>';
  if (it.status !== 'blocked') str += '      <button type="button" class="btn btn-sm btn-outline-danger btn_list_action" data-action="block" data-id="' + it.id + '">중단·차단</button>';
  else str += '      <button type="button" class="btn btn-sm btn-outline-danger blacklist_open_btn">차단 관리</button>';
  str += '      </div>';
  str += '    </div>';
  str += '  </td>';
  return str;
}

function make_list(list) {
  cached_download_list = list || [];
  var tbody = $('#download_list_tbody');
  if (!tbody.length) return;
  tbody.html(cached_download_list.map(function (item) {
    return '<tr data-download-id="' + queue_escape_html(item.id) + '">' + download_list_row_html(item) + '</tr>';
  }).join('') || download_list_empty_row);
  restore_download_list_scroll();
}

function update_download_list_rows(tbody, list) {
  var previous = new Map(cached_download_list.map(function (item) { return [String(item.id), item]; }));
  cached_download_list = list;
  if (!list.length) {
    if (!tbody.firstElementChild || !tbody.firstElementChild.hasAttribute('data-download-empty')) tbody.innerHTML = download_list_empty_row;
    return;
  }

  var ids = new Set(list.map(function (item) { return String(item.id); }));
  var rows = new Map();
  Array.from(tbody.children).forEach(function (row) {
    var id = row.getAttribute('data-download-id');
    if (ids.has(id)) rows.set(id, row);
    else row.remove();
  });
  var next = tbody.firstElementChild;
  list.forEach(function (item) {
    var id = String(item.id);
    var row = rows.get(id);
    var before = previous.get(id);
    var html = download_list_row_html(item);
    if (!row) {
      row = document.createElement('tr');
      row.setAttribute('data-download-id', id);
      row.innerHTML = html;
    } else if (!before || download_list_row_html(before) !== html) {
      row.innerHTML = html;
    }
    if (row !== next) tbody.insertBefore(row, next);
    next = row.nextElementSibling;
  });
}

function set_download_search_scope(value) {
  var placeholders = {all:'ID/제목/파일명/링크 검색', id:'작업 ID 정확히 입력',
    title:'제목 검색', file_name:'파일명 검색', link:'Magnet/ED2K 링크 검색'};
  if (!Object.prototype.hasOwnProperty.call(placeholders, value)) value = 'all';
  $('#download_search_scope').val(value);
  $('#search_word').attr('placeholder', placeholders[value]);
  localStorage.setItem(sub + '_download_search_scope', value);
}

$(document).on('change', '#download_search_scope', function () {
  if ($('#download_list_tbody').length === 0) return;
  set_download_search_scope($(this).val());
  localStorage.setItem(sub + '_current_page', '1');
  window.globalRequestSearch('1', false);
});

$(document).on('change', '#status_filter, #feed_select, #engine_select', function () {
  if ($('#download_list_tbody').length === 0) return;
  localStorage.setItem(sub + '_' + this.id, $(this).val());
  localStorage.setItem(sub + '_current_page', '1');
  window.globalRequestSearch('1', false);
});

$(document).on('change', '#page_size', function () {
  if ($('#download_list_tbody').length === 0) return;
  localStorage.setItem(sub + '_page_size', $(this).val());
  localStorage.setItem(sub + '_current_page', '1');
  window.globalRequestSearch('1', false);
});

$('#reset_btn').click(function (e) {
  e.preventDefault();
  if ($('#download_list_tbody').length === 0) return;

  $('#status_filter').val('all');
  $('#search_word').val('');
  set_download_search_scope('all');
  $('#page_size').val('25');
  download_list_filter_ids.forEach(function (id) {
    $('#' + id).val('all');
    localStorage.setItem(sub + '_' + id, 'all');
  });

  localStorage.setItem(sub + '_search_word', '');
  localStorage.setItem(sub + '_status_filter', 'all');
  localStorage.setItem(sub + '_page_size', '25');
  localStorage.setItem(sub + '_current_page', '1');

  window.globalRequestSearch('1', false);
});

$('#search').click(function (e) {
  e.preventDefault();
  if ($('#download_list_tbody').length === 0) return;
  var word = ($('#search_word').val() || '').trim();
  localStorage.setItem(sub + '_search_word', word);
  localStorage.setItem(sub + '_current_page', '1');
  window.globalRequestSearch('1', false);
});

$('#search_word').keydown(function (e) {
  if (e.which === 13) {
    e.preventDefault();
    if ($('#download_list_tbody').length === 0) return;
    var word = ($('#search_word').val() || '').trim();
    localStorage.setItem(sub + '_search_word', word);
    localStorage.setItem(sub + '_current_page', '1');
    window.globalRequestSearch('1', false);
  }
});

var download_retry_modal = null;
var download_retry_submitting = false;

function render_redownload_chain(modal) {
  var rows = modal.chain.map(function (engine, index) {
    return '<tr><td>' + (index + 1) + '</td><td class="text-break">' + queue_escape_html(engine) +
      '</td><td><div class="btn-group btn-group-sm">' +
      '<button type="button" class="btn btn-secondary redownload-chain-action" data-index="' + index + '" data-dir="up" aria-label="위로"' + (index === 0 ? ' disabled' : '') + '>▲</button>' +
      '<button type="button" class="btn btn-secondary redownload-chain-action" data-index="' + index + '" data-dir="down" aria-label="아래로"' + (index === modal.chain.length - 1 ? ' disabled' : '') + '>▼</button>' +
      '<button type="button" class="btn btn-danger redownload-chain-action" data-index="' + index + '">제외</button></div></td></tr>';
  });
  $('#modal_retry_engine_rows').html(rows.join(''));
  var pikpakAvailable = current_downloaders.some(function (engine) {
    return engine.engine_type === 'pikpak' && !engine.auto_disabled &&
      ['false', 'off', '0', ''].indexOf(String(engine.enabled).trim().toLowerCase()) !== -1 &&
      modal.chain.some(function (name) { return name.trim().toLowerCase() === engine.name.trim().toLowerCase(); });
  });
  $('#modal_retry_pikpak_option').toggle(pikpakAvailable);
  var pikpakOption = $('#modal_retry_pikpak_vip_override').prop('disabled', !pikpakAvailable);
  if (!pikpakAvailable) pikpakOption.prop('checked', false);
  $('#modal_retry_chain_preview').text(modal.chain.join(' → ') || (modal.profile ? '엔진을 1개 이상 추가해주세요.' : '프로필을 선택하세요'));
  $('#modal_retry_add_engine').prop('disabled', !modal.ready || !modal.profile);
  $('#btn_confirm_retry_execute').prop('disabled', !modal.ready || !modal.chain.length || download_retry_submitting);
}

function open_download_retry_modal(item, action) {
  if (download_retry_submitting) return;
  var redownload = action === 'redownload';
  var modal = {action: action, id: item.id, item: item, profiles: [], chain: []};
  download_retry_modal = modal;
  $('#modal_retry_item_title').text(item.title || ('ID: ' + item.id));
  $('#modal_retry_title').text(redownload ? '다시 받기' : '다운로드 초기화');
  $('#modal_retry_execute_label').text(redownload ? '다시 받기' : '초기화');
  $('#modal_retry_initialize_help').toggle(!redownload);
  $('#modal_retry_redownload_help').toggle(redownload);
  $('#modal_retry_redownload_options').toggle(redownload);
  $('#modal_retry_pikpak_option').toggle(false);
  $('#modal_retry_pikpak_vip_override').prop('checked', false).prop('disabled', true);
  if (redownload) {
    $('#modal_retry_keep_remote').prop('checked', false);
    $('#modal_retry_delete_remote').prop('checked', true);
    $('#modal_retry_engine, #modal_retry_engine_rows').empty();
    $('#modal_retry_add_engine').prop('disabled', true);
  }
  var finished = ['completed', 'failed', 'cancelled', 'blocked'].indexOf(item.status) !== -1;
  $('#modal_retry_redownload_intro').text(finished
    ? '이 항목을 처음부터 다시 다운로드할 수 있도록 준비합니다.'
    : '실행 중인 업로드·전송이 있으면 종료를 확인한 뒤 처음부터 다시 받기를 준비합니다.');
  var select = $('#modal_retry_profile_select');
  select.empty().prop('disabled', true);
  $('#modal_retry_profile_status').text('현재 프로필을 불러오는 중…');
  $('#modal_retry_chain_preview, #modal_retry_dest_preview').text('—');
  $('#btn_confirm_retry_execute').prop('disabled', true);
  $('#download_retry_modal').modal('show');

  function populate(profiles, failed) {
    if (download_retry_modal !== modal) return;
    modal.profiles = profiles;
    select.append('<option value="">' + (redownload ? '프로필을 선택하세요' : '현재 프로필·우선순위 유지') + '</option>');
    profiles.forEach(function (profile) {
      select.append('<option value="' + queue_escape_html(profile.name) + '">' + queue_escape_html(profile.name) + '</option>');
    });
    var preferred = ((item.upload_state || {}).routing || {}).profile_name;
    if (redownload && preferred === undefined && item.feed_name) {
      var feed = item.feed_name.trim().toLowerCase();
      var match = profiles.find(function (profile) {
        return (profile.feeds || []).some(function (name) {
          return ['*', feed].indexOf(String(name).trim().toLowerCase()) !== -1;
        });
      });
      preferred = match && match.name;
    }
    modal.originalProfile = preferred;
    modal.ready = !redownload || profiles.length > 0;
    if (redownload) {
      var engines = $('#modal_retry_engine');
      current_downloaders.forEach(function (engine) {
        var name = queue_escape_html(engine.name);
        engines.append('<option value="' + name + '">' + name + '</option>');
      });
    } else $('#btn_confirm_retry_execute').prop('disabled', !modal.ready);
    select.val(redownload && profiles.some(function (profile) { return profile.name === preferred; }) ? preferred : '');
    select.prop('disabled', false).trigger('change');
    $('#modal_retry_profile_status').text(failed ? '현재 프로필을 불러오지 못했습니다.' :
      (redownload && profiles.length === 0 ? '저장된 다운로드 프로필이 없습니다.' : ''));
  }
  load_retry_profiles(function (profiles) { populate(profiles, false); }, function () { populate([], true); });
}

$('#download_retry_modal').on('hidden.bs.modal', function () {
  download_retry_modal = null;
});

$('#modal_retry_profile_select').change(function () {
  var modal = download_retry_modal;
  if (!modal) return;
  var pName = $(this).val();
  var pObj = modal.profiles.find(function (p) { return p.name === pName; });
  var redownload = modal.action === 'redownload';
  if (redownload) {
    modal.profile = pObj;
    modal.chain = ((pObj || {}).priority_chain || []).slice();
    render_redownload_chain(modal);
  }
  if (pObj) {
    var profileChain = pObj.priority_chain || [];
    var engines = redownload ? [profileChain[0] || ''] : profileChain;
    var override = redownload && pName === modal.originalProfile && ((modal.item.upload_state || {}).routing || {}).destination;
    var destStr = engines.map(function (engine) {
      var dest = override || ui_profile_destination(pObj, engine);
      var path = dest.complete_path;
      if (dest.type === 'local' && (path == null || (typeof path === 'string' && !path.trim()))) {
        var config = current_downloaders.find(function (d) {
          return String(d.name).trim().toLowerCase() === String(engine).trim().toLowerCase();
        }) || {};
        var root = 'complete_root' in config ? config.complete_root : configured_upload_roots.complete_root;
        var folder = ui_profile_folder(pObj);
        path = ((redownload && config.engine_type === 'cd2') || ui_relative_path_error(root) || ui_relative_path_error(folder, true)) ? '' : root + '/' + folder;
      }
      return engine + ': ' + (dest.type || '미설정') + (path && !dest._path_error ? ' · ' + path : '');
    }).join(' / ');

    if (!redownload) $('#modal_retry_chain_preview').text(profileChain.join(' -> ') || '(비어있음)');
    $('#modal_retry_dest_preview').text(destStr);
  } else if (modal.action === 'retry') {
    $('#modal_retry_chain_preview').text('(현재 프로필·우선순위 유지)');
    $('#modal_retry_dest_preview').text('(기존 목적지 설정 유지)');
  } else {
    $('#modal_retry_chain_preview').text('프로필을 선택하세요');
    $('#modal_retry_dest_preview').text('—');
  }
});

$(document).on('click', '#modal_retry_add_engine', function () {
  var modal = download_retry_modal;
  if (!modal || modal.action !== 'redownload' || !modal.ready || !modal.profile || download_retry_submitting) return;
  var engine = $('#modal_retry_engine').val();
  if (!engine || modal.chain.some(function (name) { return name.trim().toLowerCase() === engine.trim().toLowerCase(); })) return;
  modal.chain.push(engine);
  render_redownload_chain(modal);
});
$(document).on('click', '.redownload-chain-action', function () {
  var modal = download_retry_modal;
  if (!modal || modal.action !== 'redownload' || !modal.ready || download_retry_submitting) return;
  var index = Number($(this).data('index'));
  if (!Number.isInteger(index) || index < 0 || index >= modal.chain.length) return;
  var direction = $(this).data('dir');
  if (!direction) modal.chain.splice(index, 1);
  else {
    var next = index + (direction === 'up' ? -1 : 1);
    if (next < 0 || next >= modal.chain.length) return;
    var engine = modal.chain[index];
    modal.chain[index] = modal.chain[next];
    modal.chain[next] = engine;
  }
  render_redownload_chain(modal);
});

$(document).on('click', '.btn_list_action', function (e) {
  e.preventDefault();
  var act = $(this).data('action');
  var id = $(this).data('id');
  var item = cached_download_list.find(function (x) { return String(x.id) === String(id); });
  var titleText = item ? item.title : ('ID: ' + id);
  var actionButton = $(this);
  if (act === 'redownload' || (act === 'retry' && actionButton.data('role') === 'initialize')) {
    if (item) open_download_retry_modal(item, act);
    return;
  }
  if (act === 'stop_transfer' && (actionButton.prop('disabled') || !confirm_stop_transfer())) return;
  if (act === 'stop_transfer') actionButton.prop('disabled', true);

  if (act === 'block' && !confirm('전송을 즉시 중단하고 이 콘텐츠를 차단하시겠습니까?\n로컬 스테이징과 원격 임시 업로드 파일도 삭제합니다.')) return;
  if (act === 'force_complete') {
    if (!confirm('[' + id + '번 항목]\n"' + titleText + '"\n\n해당 작업을 최종 완료(completed) 상태로 변경하시겠습니까?')) return;
  } else if (act === 'delete') {
    if (!confirm('[' + id + '번 항목]\n"' + titleText + '"\n\n해당 작업을 완전히 삭제하시겠습니까?')) return;
  }

  var refreshList = capture_download_list_action_refresh();
  notify('작업 요청 중...', 'info');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/item_action',
    type: 'POST',
    data: { action: act, id: id },
    dataType: 'json',
    complete: function () { if (act === 'stop_transfer') actionButton.prop('disabled', false); },
    success: function (data) {
      if (data.ret === 'success') {
        notify(data.msg || '작업이 처리되었습니다.', data.warning ? 'warning' : 'success');
        refreshList();
      } else {
        notify(data.msg || '실패', 'warning');
        if (act === 'stop_transfer') refreshList();
      }
    }
  });
});

$(document).on('click', '#btn_confirm_retry_execute', function (e) {
  e.preventDefault();
  var modal = download_retry_modal;
  if (!modal || !modal.ready || download_retry_submitting) return;
  var redownload = modal.action === 'redownload';
  var pName = $('#modal_retry_profile_select').val();
  if (redownload && !modal.profiles.some(function (profile) { return profile.name === pName; })) {
    notify('현재 설정에 있는 다운로드 프로필을 선택해주세요.', 'warning');
    return;
  }

  var data = {action: modal.action, id: modal.id, profile_name: pName};
  if (redownload) {
    if (!modal.chain.length) return;
    var deleteRemote = $('#modal_retry_delete_remote').is(':checked');
    if (deleteRemote) {
      var targets = [modal.item.current_engine_name].concat(modal.item.priority_chain || [], modal.chain).filter(Boolean);
      var names = Array.from(new Set(targets)).join(', ');
      if (!window.confirm('기존 원격 작업의 삭제를 시도한 뒤 다시 받을까요?\n대상 엔진: ' + names)) return;
    }
    data.engine_chain = JSON.stringify(modal.chain);
    data.delete_remote = deleteRemote ? 'true' : 'false';
    var pikpakOption = $('#modal_retry_pikpak_vip_override');
    if (!pikpakOption.prop('disabled') && pikpakOption.is(':checked')) data.pikpak_vip_override = 'true';
  }
  download_retry_submitting = true;
  var button = $(this).prop('disabled', true);
  var fromQueue = $('#active_queue_tbody').length > 0;
  var generation = queue_page_generation;
  var refreshItems = fromQueue ? request_active_queue : capture_download_list_action_refresh();
  notify(redownload ? '다시 받기를 준비합니다…' : '기존 작업·다운로드 결과 정리 및 초기화 중...', 'info');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/item_action',
    type: 'POST',
    data: data,
    dataType: 'json',
    complete: function () {
      download_retry_submitting = false;
      button.prop('disabled', redownload && !modal.chain.length);
    },
    success: function (data) {
      if (fromQueue && (queue_page_closed || generation !== queue_page_generation)) return;
      if (data.ret === 'success') {
        notify(data.msg || (redownload ? '다시 받기를 준비했습니다.' : '초기화했습니다.'), data.warning ? 'warning' : 'success');
        $('#download_retry_modal').modal('hide');
        refreshItems();
      } else {
        notify(data.msg || (redownload ? '다시 받기 준비 실패' : '초기화 실패'), 'warning');
      }
    },
    error: function () {
      notify('작업 요청 결과를 확인하지 못했습니다.', 'warning');
    }
  });
});

// -----------------------------------------------------------------------------
// [DOWNLOAD: SETTING 화면 로직]
// -----------------------------------------------------------------------------
function init_dl_engine_editor() {
  if ($('#download_script_code_editor').length && !dl_engine_editor && window.ace) {
    dl_engine_editor = ace.edit('download_script_code_editor');
    dl_engine_editor.setTheme('ace/theme/monokai');
    dl_engine_editor.session.setMode('ace/mode/python');
    dl_engine_editor.setFontSize(13);
    dl_engine_editor.setShowPrintMargin(false);
    dl_engine_editor.session.setTabSize(4);
    dl_engine_editor.session.setUseSoftTabs(true);
    dl_engine_editor.session.setUseWrapMode(true);
    feeder_ace_instances.push(dl_engine_editor);
  }
}

function init_dl_trans_editor() {
  if ($('#transporter_script_code_editor').length && !dl_trans_editor && window.ace) {
    dl_trans_editor = ace.edit('transporter_script_code_editor');
    dl_trans_editor.setTheme('ace/theme/monokai');
    dl_trans_editor.session.setMode('ace/mode/python');
    dl_trans_editor.setFontSize(13);
    dl_trans_editor.setShowPrintMargin(false);
    dl_trans_editor.session.setTabSize(4);
    dl_trans_editor.session.setUseSoftTabs(true);
    dl_trans_editor.session.setUseWrapMode(true);
    feeder_ace_instances.push(dl_trans_editor);
  }
}

$('#download_use_local_staging').change(function () { use_collapse('download_use_local_staging'); });
$('#download_use_gdrive_pool').change(function () { use_collapse('download_use_gdrive_pool'); });
$('#download_gdrive_use_impersonate').change(function () { use_collapse('download_gdrive_use_impersonate'); });

$('#download_script_modal').on('shown.bs.modal', function () {
  init_dl_engine_editor();
  if (dl_engine_editor) {
    dl_engine_editor.resize();
    dl_engine_editor.renderer.updateFull();
  }
});

$('#transporter_script_modal').on('shown.bs.modal', function () {
  init_dl_trans_editor();
  if (dl_trans_editor) {
    dl_trans_editor.resize();
    dl_trans_editor.renderer.updateFull();
  }
});

function load_all_download_config() {
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/load_downloaders',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_downloaders = data.downloaders || [];
      available_engine_schemas = data.schemas || [];
      available_transporter_schemas = data.transporter_schemas || available_transporter_schemas;
      render_downloaders(current_downloaders);
      render_profiles(current_profiles);
      update_engine_type_dropdown();
    }
  });

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/load_profiles',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_profiles = data.profiles || [];
      available_feeds = data.feeds || [];
      available_transporter_schemas = data.transporter_schemas || [];
      current_downloaders = data.downloaders || current_downloaders;
      render_profiles(current_profiles);
      render_downloaders(current_downloaders);
    }
  });

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/load_accounts',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      current_accounts = data.accounts || [];
      render_accounts(current_accounts, data.stats || {});
    }
  });
}

function downloader_enabled(value) {
  if (value === undefined || value === null) return true;
  return value === true || value === 1 || ['true', 'on', '1'].indexOf(String(value).trim().toLowerCase()) !== -1;
}

function set_downloader_enabled(value) {
  var enabled = downloader_enabled(value);
  var checkbox = $('#dl_enabled');
  checkbox.prop('checked', enabled);
  try { checkbox.bootstrapToggle(enabled ? 'on' : 'off'); } catch (err) { checkbox.trigger('change'); }
  checkbox.data('initial-enabled', enabled);
}

function render_downloaders(data) {
  var tbody = $('#downloader_list_tbody');
  if (!tbody.length) return;
  if (!data || data.length === 0) {
    tbody.html('<tr><td colspan="5" class="py-4 text-muted">등록된 다운로더 엔진이 없습니다.</td></tr>');
    return;
  }
  var str = '';
  for (var i = 0; i < data.length; i++) {
    var item = data[i];
    var isEnabled = downloader_enabled(item.enabled);
    var statusBadge = isEnabled ? '<span class="badge badge-success">활성</span>' : '<span class="badge badge-secondary">중지</span>';
    var rawTimeout = (item.stalled_timeout_hours !== undefined && item.stalled_timeout_hours !== null && item.stalled_timeout_hours !== '') ? parseInt(item.stalled_timeout_hours) : 24;
    var timeoutStr = (rawTimeout <= 0) ? '<span class="text-info font-weight-bold">타임아웃 무제한</span>' : rawTimeout + '시간 타임아웃';
    if (item.engine_type === 'alldebrid') {
      var webdavHours = item.webdav_failure_timeout_hours === undefined ? 24 : Number(item.webdav_failure_timeout_hours);
      timeoutStr += '<br>WebDAV 실패 유예: ' + (webdavHours === 0 ? '무제한' : webdavHours + '시간');
    }

    var connDetail = '';
    if (item.engine_type === 'qbittorrent') {
      connDetail = 'URL: ' + (item.url || '-') + ' | 저장: ' + (item.save_path || '-');
    } else if (item.engine_type === 'cd2') {
      connDetail = 'CD2 API: ' + (item.cd2_addr || '127.0.0.1') + ':' + (item.cd2_port || 19798) +
        ' | WebDAV 리모트: ' + queue_escape_html(String(item.remote_name || '').trim() || 'cd2');
    } else {
      // 커스텀 엔진(AllDebrid, PikPak 등): 식별용 주요 설정값 동적 표시
      var keys = Object.keys(item).filter(function (k) {
        return ['name', 'engine_type', 'enabled', 'stalled_timeout_hours', 'missing_timeout_hours', 'webdav_failure_timeout_hours', 'default_destination', 'direct_url_transfer', 'direct_url_rclone_fallback', 'cd2_direct_worker'].indexOf(k) === -1 && !/key|token|secret|password|credential/i.test(k);
      });
      connDetail = keys.slice(0, 3).map(function (k) {
        var val = item[k];
        if (typeof val === 'string' && val.length > 20) val = val.substring(0, 20) + '...';
        return k + ': ' + val;
      }).join(' | ') || '-';
    }

    var typeLabel = item.engine_type === 'cd2' ? '115 클라우드 (CD2 연동)' : item.engine_type;
    var schema = available_engine_schemas.find(function (entry) { return entry.engine_id === item.engine_type; });
    var hasDirectURL = schema && (schema.config_schema || []).some(function (entry) { return entry.name === 'direct_url_transfer'; });
    if (hasDirectURL) {
      var legacyWorkerOnly = item.engine_type === 'cd2' && item.direct_url_transfer === undefined && item.cd2_direct_worker !== undefined && item.cd2_direct_worker !== null && downloader_enabled(item.cd2_direct_worker);
      var mode = legacyWorkerOnly ? '115open URL (기존 워커 전용)' : ((item.direct_url_transfer !== undefined && downloader_enabled(item.direct_url_transfer)) ? 'HTTP(S) 직접 URL' : (item.engine_type === 'cd2' ? 'WebDAV 리모트' : '기존 Rclone/마운트'));
      connDetail += '<br>원본 전송: ' + mode;
    }
    str += '<tr>';
    str += '  <td class="font-weight-bold">' + queue_escape_html(item.name) + '</td>';
    str += '  <td><span class="badge badge-info">' + queue_escape_html(typeLabel) + '</span><br><small>기본 목적지: ' + queue_escape_html((item.default_destination || {}).type || '미설정') + '</small></td>';
    str += '  <td>' + statusBadge + '<br><small class="text-muted">' + timeoutStr + '</small></td>';
    str += '  <td class="text-left small">' + connDetail + '</td>';
    str += '  <td>';
    str += '    <div class="btn-group btn-group-sm">';
    str += '      <button type="button" class="btn btn-primary text-white edit_dl_btn" data-index="' + i + '" data-name="' + queue_escape_html(item.name) + '">수정</button>';
    str += '      <button type="button" class="btn btn-danger text-white delete_dl_btn" data-name="' + item.name + '">삭제</button>';
    str += '    </div>';
    str += '  </td>';
    str += '</tr>';
  }
  tbody.html(str);
}

function update_engine_type_dropdown(selected_type) {
  var select = $('#dl_engine_type');
  select.empty();
  if (selected_type && !available_engine_schemas.some(function (schema) { return schema.engine_id === selected_type; })) {
    select.append('<option selected value="' + queue_escape_html(selected_type) + '">사용 불가: ' + queue_escape_html(selected_type) + '</option>');
  }
  if (!available_engine_schemas || available_engine_schemas.length === 0) {
    select.append('<option value="">-- 등록된 엔진 없음 --</option>');
    return;
  }
  for (var i = 0; i < available_engine_schemas.length; i++) {
    var schema = available_engine_schemas[i];
    var isSel = (schema.engine_id === selected_type) ? 'selected' : '';
    select.append('<option value="' + schema.engine_id + '" ' + isSel + '>' + schema.engine_name + ' (' + schema.engine_id + ')</option>');
  }
}

function render_dynamic_engine_fields(engine_id, current_values) {
  var container = $('#dl_dynamic_engine_fields');
  container.empty();

  var schemaObj = available_engine_schemas.find(function (s) { return s.engine_id === engine_id; });
  if (!schemaObj || !schemaObj.config_schema || schemaObj.config_schema.length === 0) {
    container.html('<div class="text-muted small p-2 text-center">해당 엔진에 별도 설정 항목이 없습니다.</div>');
    return;
  }

  var html = '<hr><h6 class="text-info font-weight-bold mb-3"><i class="fa fa-sliders mr-1"></i>' + schemaObj.engine_name + ' 상세 설정</h6>';
  var fields = schemaObj.config_schema;

  for (var i = 0; i < fields.length; i++) {
    var f = fields[i];
    var val = (current_values && current_values[f.name] !== undefined) ? current_values[f.name] : (f.default !== undefined ? f.default : '');
    if (engine_id === 'cd2' && f.name === 'direct_url_transfer' && current_values && current_values.direct_url_transfer === undefined) {
      val = ['true', '1', 'on'].indexOf(String(current_values.cd2_direct_worker).toLowerCase()) >= 0;
    }
    if ((!current_values || current_values[f.name] === undefined) && f.name === 'use_impersonate') {
      val = $('#download_gdrive_use_impersonate').is(':checked');
    }
    var ph = f.placeholder || '';
    var descHtml = f.desc ? '<small class="form-text text-muted">' + f.desc + '</small>' : '';

    var stacked = f.name === 'direct_url_rclone_fallback';
    var cd2Fallback = stacked && engine_id === 'cd2';
    html += '<div class="form-group ' + (stacked && !cd2Fallback ? 'pl-3' : 'row') + ' mb-2"' +
      (f.depends_on ? ' data-engine-depends-on="' + f.depends_on + '"' : '') + '>';
    if (stacked) {
      if (cd2Fallback) html += '  <div class="col-sm-9 offset-sm-3">';
      html += '  <label for="dl_field_direct_url_rclone_fallback" class="d-block col-form-label text-left text-wrap font-weight-bold">↳ ' +
        f.label + '</label>';
      html += '  <div>';
    } else {
      html += '  <label class="col-sm-3 col-form-label text-right font-weight-bold">' +
        (f.depends_on ? '<span class="ml-3">↳ </span>' : '') + f.label + '</label>';
      html += '  <div class="col-sm-9">';
    }

    if (f.type === 'checkbox') {
      var isChk = (val === true || val === 'true' || val === 'On' || val === 'on') ? 'checked' : '';
      if ((engine_id === 'pikpak' && f.name === 'cached_only') || f.name === 'direct_url_rclone_fallback') {
        isChk = ['false', '0', 'off', 'no'].indexOf(String(val).trim().toLowerCase()) < 0 ? 'checked' : '';
      }
      if (f.name === 'direct_url_transfer') {
        isChk = ['true', 'on', '1'].indexOf(String(val).toLowerCase()) >= 0 ? 'checked' : '';
      }
      html += '    <div><input type="checkbox" id="dl_field_' + f.name + '" data-toggle="toggle" data-on="On" data-off="Off" data-size="small" ' + isChk + '></div>';
    } else if (f.type === 'number') {
      html += '    <input type="number" id="dl_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '"' + (f.min !== undefined ? ' min="' + f.min + '"' : '') + (f.max !== undefined ? ' max="' + f.max + '"' : '') + (f.step !== undefined ? ' step="' + f.step + '"' : '') + '>';
    } else if (f.type === 'password') {
      html += '    <input type="password" id="dl_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '">';
    } else if (engine_id === 'pikpak' && f.name === 'remote_name') {
      html += '<div class="input-group input-group-sm flex-wrap">';
      html += '<input type="text" id="dl_field_remote_name" class="form-control form-control-sm" style="flex:0 1 190px;min-width:120px;max-width:100%" value="' + queue_escape_html(val) + '" placeholder="' + queue_escape_html(ph) + '">';
      html += '<div class="input-group-append flex-wrap">';
      html += '<button type="button" class="btn btn-outline-info pikpak_rclone_auth_btn" data-action="validate">Rclone 설정 검증</button>';
      html += '<button type="button" class="btn btn-secondary ml-2 pikpak_rclone_auth_btn" data-action="import">인증 정보 가져오기</button></div></div>';
      html += '<small id="pikpak_rclone_auth_result" class="form-text text-muted" role="status"></small>';
    } else {
      html += '    <input type="text" id="dl_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '">';
    }

    html += descHtml;
    html += '  </div>';
    if (cd2Fallback) html += '  </div>';
    html += '</div>';
  }
  container.html(html);

  try {
    container.find('input[data-toggle="toggle"]').bootstrapToggle();
  } catch (err) {}
  container.find('[data-engine-depends-on]').each(function () {
    var row = $(this);
    var parent = container.find('#dl_field_' + row.attr('data-engine-depends-on'));
    function refresh() { row.toggle(parent.is(':checked')); }
    parent.on('change', refresh);
    refresh();
  });
}

$('#dl_engine_type').change(function () {
  render_dynamic_engine_fields($(this).val(), null);
  cd2_batch_generation++;
  clearTimeout(cd2_batch_timer);
  $('#cd2_completed_batch_btn').toggle(cd2_batch_visible());
  $('#cd2_completed_batch_status').prop('open', false).hide();
  if (cd2_batch_visible()) cd2_batch_request('status');
});

$(document).on('input change', '#dl_field_remote_name, #dl_field_username', function () {
  if ($('#dl_engine_type').val() === 'pikpak') $('#pikpak_rclone_auth_result').text('');
});

$(document).on('click', '.pikpak_rclone_auth_btn', function (e) {
  e.preventDefault();
  if ($('#dl_engine_type').val() !== 'pikpak') return;
  var remote = $('#dl_field_remote_name').val().trim();
  var username = $('#dl_field_username').val().trim();
  var action = $(this).data('action');
  var buttons = $('.pikpak_rclone_auth_btn');
  var result = $('#pikpak_rclone_auth_result');
  if (buttons.prop('disabled')) return;
  if (!remote) { result.text('Rclone 리모트명을 입력해주세요.'); return; }
  function is_current() {
    return $('#dl_engine_type').val() === 'pikpak' && $('#dl_field_remote_name').val().trim() === remote && $('#dl_field_username').val().trim() === username;
  }
  buttons.prop('disabled', true);
  result.text(action === 'validate' ? 'Rclone 설정·연결 확인 중...' : 'Rclone 인증 정보 확인 중...');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/pikpak_rclone_auth', type: 'POST', dataType: 'json',
    data: {remote_name: remote, username: username, action: action},
    success: function (data) {
      if (!is_current()) return;
      if (data.ret === 'success' && action === 'import' && data.user) {
        if (username && username.toLowerCase() !== String(data.user).toLowerCase()) {
          result.text('PikPak 계정 불일치: 입력한 계정을 확인해주세요.'); return;
        }
        if (!username) $('#dl_field_username').val(data.user);
      }
      result.text(data.msg || 'Rclone 인증 정보를 확인하지 못했습니다.');
    },
    error: function () { if (is_current()) result.text('Rclone 인증 정보를 불러오지 못했습니다.'); },
    complete: function () { buttons.prop('disabled', false); }
  });
});

$(document).on('click', '#downloader_add_btn', function (e) {
  e.preventDefault();
  $('#downloader_modal_title').text('다운로더 엔진 추가');
  $('#downloader_mode').val('add');
  $('#dl_name').val('').prop('readonly', false);
  set_downloader_enabled(true);

  var default_engine = available_engine_schemas.length > 0 ? available_engine_schemas[0].engine_id : '';
  update_engine_type_dropdown(default_engine);
  render_dynamic_engine_fields(default_engine, null);
  update_engine_dest_type_dropdown('local');
  render_dynamic_dest_fields('local', {});
  set_engine_roots({});
  cd2_batch_reset(null);

  $('#downloader_modal').modal('show');
});

$(document).on('click', '.edit_dl_btn', function (e) {
  e.preventDefault();
  var idx = $(this).data('index');
  var name = $(this).data('name') || (current_downloaders[idx] || {}).name;
  if (!name) { notify('엔진 목록을 다시 조회한 뒤 수정해주세요.', 'warning'); return; }
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/load_downloaders',
    type: 'POST', dataType: 'json',
    success: function (data) {
      if (!data || !Array.isArray(data.downloaders)) { notify('최신 엔진 설정을 확인하지 못했습니다.', 'warning'); return; }
      current_downloaders = data.downloaders;
      if (data.schemas) available_engine_schemas = data.schemas;
      if (data.transporter_schemas) available_transporter_schemas = data.transporter_schemas;
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      render_downloaders(current_downloaders);
      var item = current_downloaders.find(function (engine) { return String(engine.name).trim().toLowerCase() === String(name).trim().toLowerCase(); });
      if (!item) { notify('해당 엔진 설정이 없어 수정할 수 없습니다.', 'warning'); return; }
      open_downloader_editor(item);
    },
    error: function () { notify('최신 엔진 설정을 불러오지 못했습니다.', 'warning'); }
  });
});

var cd2_batch_editor = null;
var cd2_batch_baseline = '';
var cd2_batch_timer = null;
var cd2_batch_generation = 0;
var cd2_batch_running = false;
var cd2_batch_last_success = null;

function cd2_batch_form_snapshot() {
  var values = [];
  $('#downloader_form').find('input, select, textarea').each(function () {
    if (this.id) values.push([this.id, this.type === 'checkbox' ? $(this).is(':checked') : $(this).val()]);
  });
  return JSON.stringify(values);
}

function cd2_batch_visible() {
  return !!(cd2_batch_editor && $('#downloader_mode').val() === 'edit' &&
    cd2_batch_editor.engine_type === 'cd2' && $('#dl_engine_type').val() === 'cd2');
}

function cd2_batch_reset(item) {
  clearTimeout(cd2_batch_timer);
  cd2_batch_generation++;
  cd2_batch_running = false;
  cd2_batch_last_success = null;
  cd2_batch_editor = item || null;
  cd2_batch_baseline = cd2_batch_form_snapshot();
  $('#cd2_completed_batch_btn').toggle(cd2_batch_visible()).prop('disabled', false);
  $('#cd2_completed_batch_status').prop('open', false).hide();
  $('#cd2_batch_connection').text('');
  if (cd2_batch_visible()) cd2_batch_request('status');
}

function cd2_batch_render(job) {
  if (!job) {
    cd2_batch_running = false;
    $('#cd2_completed_batch_btn').prop('disabled', false);
    $('#cd2_completed_batch_status').hide();
    return;
  }
  cd2_batch_running = ['queued', 'scanning', 'applying', 'cleaning'].indexOf(job.state) >= 0;
  $('#cd2_completed_batch_btn').prop('disabled', cd2_batch_running);
  var labels = {queued:'실행 대기', scanning:'실행 중', applying:'실행 중', cleaning:'실행 중',
    completed:'정상 종료', partial:'부분 처리 종료', failed:'실패로 종료'};
  var stage = job.stage || {queued:'접수 대기', scanning:'전체 조회', applying:'DB 반영', cleaning:'히스토리 정리'}[job.state] || '최종 결과';
  var heading = (labels[job.state] || job.state) + ' · ' + stage;
  if (job.state === 'partial') heading += ' (오류 ' + (job.errors || 0) + '건·정리 보류 ' + (job.held || 0) + '건)';
  $('#cd2_batch_heading').text(heading).toggleClass('text-danger', job.state === 'failed')
    .toggleClass('text-warning', job.state === 'partial').toggleClass('text-success', job.state === 'completed');
  $('#cd2_batch_job').text('작업 ID: ' + job.job_id);
  function progress(key, label, value, total, unit, active, done) {
    value = Number(value) || 0; total = Number(total) || 0;
    var percent = total > 0 ? Math.min(100, Math.max(0, value * 100 / total)) : 0;
    var state = done ? '완료' : active && cd2_batch_running ? '진행 중' : value ? '중단/대기' : '대기';
    var text = label + ' · ' + state + ' · ' + value + '/' + total + unit + ' ' + percent.toFixed(1) + '%';
    if (key === 'cleanup' && total === 0) text = label + ' · ' + (job.apply_done || done ? '삭제 대상 없음' : '대상 확정 대기');
    $('#cd2_batch_' + key + '_label').text(text);
    $('#cd2_batch_' + key + '_bar').css('width', percent + '%')
      .attr('aria-valuenow', percent.toFixed(1)).attr('aria-valuetext', text)
      .toggleClass('progress-bar-striped progress-bar-animated', !!(active && cd2_batch_running))
      .toggleClass('bg-success', !!done).toggleClass('bg-warning', !done && !cd2_batch_running && value > 0);
  }
  progress('scan', '전체 조회', job.page, job.pages, '페이지', job.state === 'scanning', job.scan_done);
  progress('apply', 'DB 연계/상태 인계', job.processed_completed, job.remote_completed, '건', job.state === 'applying', job.apply_done);
  progress('cleanup', '히스토리 삭제 요청', job.cleanup_processed, job.cleanup_total, '건', job.state === 'cleaning', job.cleanup_done);
  var fields = [['page','현재 페이지'], ['pages','예상 총 페이지'], ['scanned','조회'],
    ['remote_completed','원격 완료'], ['matched','DB 매칭'], ['applied','다음 단계 인계'],
    ['already_completed','기존 최종 완료'], ['cleanup_total','삭제 요청 대상'],
    job.cleanup_accepted == null ? ['deleted','과거 삭제 확인'] : ['cleanup_accepted','삭제 요청 수락'],
    ['external','외부/수동 완료'], ['ambiguous','식별/연계 충돌'], ['held','인계 보류'], ['cleanup_failed','요청 실패'], ['errors','오류']];
  $('#cd2_batch_summary').html(fields.map(function (f) {
    return '<div class="col-6 col-sm-4 px-1">' + f[1] + ': ' + (Number(job[f[0]]) || 0) + '</div>';
  }).join(''));
  $('#cd2_batch_reason').text('115 클라우드의 CD2 작업 완료는 Feeder 최종 보관 완료와 다릅니다. 삭제 요청 수락은 원격 작업 이력 소멸 확인이 아닙니다. ' + (job.reason || '전체 중단 상태를 유지합니다.'));
  function stamp(value) { return value ? new Date(value * 1000).toLocaleString('sv-SE') : '—'; }
  $('#cd2_batch_times').text('시작: ' + stamp(job.created_at) + ' · 최근 처리: ' + stamp(job.updated_at) +
    '\n종료: ' + stamp(job.finished_at) + ' · 마지막 상태 수신: ' + stamp(cd2_batch_last_success));
  $('#cd2_batch_holds').text(Object.keys(job.hold_reason_counts || {}).map(function (reason) {
    return reason + ': ' + job.hold_reason_counts[reason] + '건';
  }).join('\n') || '보류 사유 없음');
  $('#cd2_batch_errors').text((job.error_details || []).slice(-5).map(function (detail) {
    return detail.stage + ' · 항목 ' + (detail.item_id || '—') + ' · 해시 ' + (detail.hash || '—') +
      ' · ' + detail.kind + ': ' + detail.message;
  }).join('\n') || '오류 없음');
  $('#cd2_completed_batch_status').show();
}

function cd2_batch_request(action) {
  if (!cd2_batch_visible()) return;
  clearTimeout(cd2_batch_timer);
  var generation = cd2_batch_generation;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/cd2_completed_batch_' + action,
    type: 'POST', dataType: 'json', data: {engine_name: cd2_batch_editor.name},
    success: function (data) {
      if (generation !== cd2_batch_generation || !cd2_batch_visible()) return;
      if (action === 'start') $('#cd2_completed_batch_status').prop('open', true);
      if (data.ret !== 'success') {
        $('#cd2_completed_batch_status').show();
        $('#cd2_batch_connection').text(data.msg || '실행 조건을 확인하세요.');
        cd2_batch_running = false;
        $('#cd2_completed_batch_btn').prop('disabled', false);
        return;
      }
      cd2_batch_last_success = Date.now() / 1000;
      $('#cd2_batch_connection').text('');
      cd2_batch_render(data.job);
      if (cd2_batch_running) cd2_batch_timer = setTimeout(function () { cd2_batch_request('status'); }, 2000);
    },
    error: function () {
      if (generation !== cd2_batch_generation) return;
      if (action === 'start') $('#cd2_completed_batch_status').prop('open', true);
      $('#cd2_completed_batch_status').show();
      $('#cd2_batch_connection').text('상태 통신 실패 · 마지막 수신 결과를 유지합니다. 서버 작업은 계속될 수 있으며 재조회 중입니다.');
      cd2_batch_timer = setTimeout(function () { cd2_batch_request('status'); }, 4000);
    }
  });
}

$(document).on('click', '#cd2_completed_batch_btn', function (e) {
  e.preventDefault();
  if (!cd2_batch_visible() || cd2_batch_running) return;
  if (cd2_batch_form_snapshot() !== cd2_batch_baseline) {
    notify('미저장 변경이 있습니다. 저장 후 모달을 다시 열어주세요.', 'warning');
    return;
  }
  if (!window.confirm('전체 히스토리를 한 번 조회하고 완료 항목을 Feeder 작업에 연결한 뒤 이력 삭제를 일괄 요청합니다. 외부/수동 완료 이력도 정리하며, 115 원본 파일은 삭제하지 않습니다. 정기 자동 정리 옵션과 조회 페이지 설정은 변경하지 않습니다.\n다운로드 파이프라인이 완전히 중단된 상태에서 실행하며 기존 실행 잠금으로 직렬화합니다. 모달을 닫아도 계속되며 취소 기능은 없습니다.')) return;
  cd2_batch_running = true;
  $('#cd2_completed_batch_btn').prop('disabled', true);
  cd2_batch_request('start');
});

$('#downloader_modal').on('hidden.bs.modal', function () { cd2_batch_reset(null); });

function open_downloader_editor(item) {
  $('#downloader_modal_title').text('다운로더 엔진 수정: ' + item.name);
  $('#downloader_mode').val('edit');
  $('#dl_name').val(item.name).prop('readonly', true);
  set_downloader_enabled(item.enabled);

  update_engine_type_dropdown(item.engine_type);
  render_dynamic_engine_fields(item.engine_type, item);
  update_engine_dest_type_dropdown((item.default_destination || {}).type || '');
  render_dynamic_dest_fields((item.default_destination || {}).type || '', item.default_destination || {});
  set_engine_roots(item);
  cd2_batch_reset({name: item.name, engine_type: item.engine_type});

  $('#downloader_modal').modal('show');
}

$(document).on('click', '#downloader_test_btn', function (e) {
  e.preventDefault();
  var name = $('#dl_name').val().trim() || 'test_engine';
  var e_type = $('#dl_engine_type').val();
  if (!e_type) { notify('엔진 타입을 선택하세요.', 'warning'); return; }

  var cfg = { name: name, engine_type: e_type };
  var schemaObj = available_engine_schemas.find(function (s) { return s.engine_id === e_type; });
  if (!schemaObj) { notify('엔진 설정 스키마를 확인할 수 없습니다. 엔진을 복구하거나 다시 선택해주세요.', 'warning'); return; }
  if (schemaObj && schemaObj.config_schema) {
    for (var i = 0; i < schemaObj.config_schema.length; i++) {
      var f = schemaObj.config_schema[i];
      var el = $('#dl_field_' + f.name);
      if (f.type === 'checkbox') cfg[f.name] = el.is(':checked');
      else if (f.type === 'number') cfg[f.name] = f.name === 'webdav_failure_timeout_hours' ? el.val() : (parseInt(el.val()) || 0);
      else if (f.type === 'password') cfg[f.name] = el.val();
      else cfg[f.name] = el.val().trim();
    }
  }

  notify('엔진 연결 테스트 중...', 'info');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/test_downloader',
    type: 'POST',
    data: { downloader_json: JSON.stringify(cfg) },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify(data.msg || '연결 성공', 'success');
      } else {
        notify('연결 실패: ' + (data.msg || '오류'), 'warning');
      }
    },
    error: function () {
      notify('연결 테스트 통신 실패', 'danger');
    }
  });
});

$(document).on('click', '#downloader_save_btn', function (e) {
  e.preventDefault();
  var button = $(this);
  if (button.prop('disabled')) return;
  var name = $('#dl_name').val().trim();
  var e_type = $('#dl_engine_type').val();
  if (!name) { notify('식별명을 입력하세요.', 'warning'); return; }
  if (!e_type) { notify('엔진 타입을 선택하세요.', 'warning'); return; }

  var cfg = {
    name: name,
    engine_type: e_type,
    enabled: $('#dl_enabled').is(':checked'),
    reenable_auto_disabled: $('#dl_enabled').is(':checked') && $('#dl_enabled').data('initial-enabled') === false
  };

  var schemaObj = available_engine_schemas.find(function (s) { return s.engine_id === e_type; });
  if (!schemaObj) { notify('엔진 설정 스키마를 확인할 수 없습니다. 엔진을 복구하거나 다시 선택해주세요.', 'warning'); return; }
  if (schemaObj && schemaObj.config_schema) {
    for (var i = 0; i < schemaObj.config_schema.length; i++) {
      var f = schemaObj.config_schema[i];
      var el = $('#dl_field_' + f.name);
      if (f.type === 'checkbox') cfg[f.name] = el.is(':checked');
      else if (f.type === 'number') cfg[f.name] = f.name === 'webdav_failure_timeout_hours' ? el.val() : (parseInt(el.val()) || 0);
      else cfg[f.name] = f.type === 'password' ? el.val() : el.val().trim();
    }
  }

  Object.assign(cfg, read_engine_roots());
  for (var rootKey of Object.keys(read_engine_roots())) {
    var rootError = ui_relative_path_error(cfg[rootKey]);
    if (rootError) { notify(rootError, 'warning'); return; }
  }
  cfg.default_destination = read_engine_default_destination();
  var effective = ui_resolve_destination_paths(cfg.default_destination, cfg, {});
  if (effective._path_error) { notify(effective._path_error, 'warning'); return; }
  if (!cfg.default_destination.type) { notify('기본 목적지를 설정해주세요.', 'warning'); return; }
  button.prop('disabled', true);
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/save_downloader',
    type: 'POST',
    data: { downloader_json: JSON.stringify(cfg) },
    dataType: 'json',
    success: function (data) {
      var result = data && typeof data.ret === 'string' ? data.ret : '';
      if ((result !== 'success' && result !== 'success_update') || !Array.isArray(data.downloaders)) {
        // 검증된 고정 문구만 표시하여 서버 응답에 섞인 인증 값의 노출을 막는다.
        var errors = {
          empty_name: '식별명을 입력하세요.',
          '업로드 루트는 유효한 비어있지 않은 상대 경로로 지정해주세요.': '업로드 루트는 유효한 비어있지 않은 상대 경로로 지정해주세요.',
          '다운로드 상위 폴더는 유효한 한 개의 폴더명으로 지정해주세요.': '다운로드 상위 폴더는 유효한 한 개의 폴더명으로 지정해주세요.',
          '임시 업로드 경로와 최종 이동 경로가 같거나 서로 포함되지 않도록 설정해주세요.': '임시 업로드 경로와 최종 이동 경로가 같거나 서로 포함되지 않도록 설정해주세요.',
          'WebDAV 실패 유예는 0~8760 사이의 정수 시간이어야 합니다.': 'WebDAV 실패 유예는 0~8760 사이의 정수 시간이어야 합니다.'
        };
        var message = Object.prototype.hasOwnProperty.call(errors, result) ? errors[result] : '다운로더 설정을 저장하지 못했습니다. 입력값을 확인하고 다시 시도하세요.';
        notify(message, 'warning');
        return;
      }
      notify('다운로더 설정이 저장되었습니다.', 'success');
      $('#downloader_modal').modal('hide');
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_downloaders = data.downloaders || [];
      render_downloaders(current_downloaders);
      render_profiles(current_profiles);
    },
    error: function () {
      notify('다운로더 설정 저장 중 통신 오류가 발생했습니다. 입력값은 유지됩니다.', 'danger');
    },
    complete: function () {
      button.prop('disabled', false);
    }
  });
});

$(document).on('click', '.delete_dl_btn', function (e) {
  e.preventDefault();
  var target_name = $(this).data('name');
  if (!confirm('[' + target_name + '] 다운로더를 삭제하시겠습니까?')) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/delete_downloader',
    type: 'POST',
    data: { name: target_name },
    dataType: 'json',
    success: function (data) {
      notify('삭제되었습니다.', 'success');
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_downloaders = data.downloaders || [];
      render_downloaders(current_downloaders);
    }
  });
});

$(document).on('click', '#download_script_manage_btn', function (e) {
  e.preventDefault();
  load_download_script_list();
  $('#download_script_modal').modal('show');
  setTimeout(function () { if (dl_engine_editor) dl_engine_editor.resize(); }, 200);
});

function load_download_script_list(selected_name) {
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/download_script_list',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      var files = data.files || [];
      var select = $('#download_script_select');
      select.empty();
      select.append('<option value="">-- 파일 선택 --</option>');
      for (var i = 0; i < files.length; i++) {
        var isSel = (files[i] === selected_name) ? 'selected' : '';
        select.append('<option value="' + files[i] + '" ' + isSel + '>' + files[i] + '</option>');
      }
      if (selected_name) {
        select.val(selected_name).trigger('change');
      } else if (files.length > 0) {
        select.val(files[0]).trigger('change');
      }
    }
  });
}

$(document).on('change', '#download_script_select', function () {
  var filename = $(this).val();
  if (!filename) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/download_script_read',
    type: 'POST',
    data: { filename: filename },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        $('#download_script_name').val(data.filename);
        $('#download_script_code').val(data.content);
        if (dl_engine_editor) dl_engine_editor.setValue(data.content, -1);
        $('#download_script_status').text('불러오기 완료');
      } else {
        notify('파일 로드 실패: ' + (data.log || data.ret), 'warning');
      }
    }
  });
});

$(document).on('click', '#download_script_new_btn', function (e) {
  e.preventDefault();
  $('#download_script_select').val('');
  $('#download_script_name').val('engine_new.py');
  var SKELETON = '# -*- coding: utf-8 -*-\nfrom feeder.util_download import BaseDownloadEngine\n\nclass CustomEngine(BaseDownloadEngine):\n    ENGINE_ID = "custom"\n    ENGINE_NAME = "커스텀 다운로더"\n    CONFIG_SCHEMA = []\n    def add_magnet(self, link, title=None, upload_path=None):\n        return True, "task_1", ""\n    def get_status(self, task_ids=None):\n        return [], ""\n    def delete_task(self, task_id):\n        return True\n';
  $('#download_script_code').val(SKELETON);
  if (dl_engine_editor) dl_engine_editor.setValue(SKELETON, -1);
  $('#download_script_status').text('새 템플릿 로드');
});

$(document).on('click', '#download_script_save_btn', function (e) {
  e.preventDefault();
  var filename = $('#download_script_name').val().trim();
  var content = dl_engine_editor ? dl_engine_editor.getValue() : $('#download_script_code').val();
  if (!filename) { notify('파일명을 입력하세요.', 'warning'); return; }

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/download_script_save',
    type: 'POST',
    data: { filename: filename, content: content },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('엔진 스크립트가 저장되었습니다.', 'success');
        $('#download_script_status').text('저장 완료 (' + filename + ')');
        load_download_script_list(data.filename);
        available_engine_schemas = data.schemas || [];
        update_engine_type_dropdown();
      } else {
        notify('저장 실패: ' + (data.log || data.ret), 'danger');
      }
    }
  });
});

$(document).on('click', '#download_script_delete_btn', function (e) {
  e.preventDefault();
  var filename = $('#download_script_name').val().trim();
  if (!filename) return;
  if (!confirm('[' + filename + '] 엔진 스크립트를 삭제하시겠습니까?')) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/download_script_delete',
    type: 'POST',
    data: { filename: filename },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('삭제되었습니다.', 'success');
        load_download_script_list();
      } else {
        notify('삭제 실패', 'danger');
      }
    }
  });
});

var configured_upload_roots = {upload_root: 'incoming', complete_root: 'uploads'};
var configured_local_staging_root = '';
$(document).on('ajaxSuccess', function (event, xhr, settings, data) {
  if (settings && settings.url && settings.url.split('?')[0].endsWith('/' + package_name + '/ajax/' + sub + '/setting_save') && data && data.ret === 'success') {
    load_all_download_config();
  }
});
function remote_destination_type(type) {
  return ['rclone_simple', 'gdrive_rotation', 'remote_worker'].indexOf(type) !== -1;
}
function destination_form_fields(schema) {
  return ((schema || {}).config_schema || []).filter(function (field) {
    return !remote_destination_type((schema || {}).transporter_id) || ['upload_path', 'complete_path', 'staging_path'].indexOf(field.name) === -1;
  });
}
function ui_relative_path_error(value, single) {
  if (typeof value !== 'string' || !value.trim() || /[:\\\x00-\x1f\x7f-\x9f]/.test(value)) return '비어있지 않은 상대 경로를 지정해주세요.';
  var parts = value.split('/');
  if ((single && parts.length !== 1) || parts.some(function (part) { return !part.trim() || part.trim() === '.' || part.trim() === '..'; })) return single ? '슬래시 없는 폴더명 하나를 지정해주세요.' : '유효한 상대 경로를 지정해주세요.';
  return '';
}
function ui_profile_folder(profile) {
  var folder = profile.destination_subfolder;
  return folder == null || (typeof folder === 'string' && !folder.trim()) ? (Object.prototype.hasOwnProperty.call(profile, 'name') ? profile.name : 'direct') : folder;
}
function ui_download_subpath(engine, profile) {
  var up = Object.prototype.hasOwnProperty.call(engine, 'upload_root') ? engine.upload_root : configured_upload_roots.upload_root;
  var folder = ui_profile_folder(profile);
  var error = ui_relative_path_error(up) || ui_relative_path_error(folder, true);
  if (error) throw new Error(error);
  return up + '/' + folder;
}
function ui_resolve_destination_paths(destination, engine, profile) {
  var result = Object.assign({}, destination);
  if (!remote_destination_type(result.type)) return result;
  var end = Object.prototype.hasOwnProperty.call(engine, 'complete_root') ? engine.complete_root : configured_upload_roots.complete_root;
  var error = ui_relative_path_error(end);
  try { result.upload_path = ui_download_subpath(engine, profile); }
  catch (exc) { error = exc.message; }
  result.complete_path = error ? '' : end + '/' + ui_profile_folder(profile);
  if (!error && (result.upload_path === result.complete_path || result.upload_path.indexOf(result.complete_path + '/') === 0 || result.complete_path.indexOf(result.upload_path + '/') === 0)) error = '임시·최종 경로가 같거나 서로 포함되지 않도록 설정해주세요.';
  if (error) { result._path_error = error; result.upload_path = ''; }
  return result;
}
function set_engine_roots(engine) {
  ['upload_root', 'complete_root'].forEach(function (key) {
    var custom = Object.prototype.hasOwnProperty.call(engine, key);
    $('#engine_' + key).val(custom ? engine[key] : '').prop('readonly', false)
      .attr('placeholder', '비워두면 DOWNLOAD 기본 설정 상속 (' + configured_upload_roots[key] + ')');
  });
}
function read_engine_roots() {
  var result = {};
  ['upload_root', 'complete_root'].forEach(function (key) {
    var value = $('#engine_' + key).val();
    if (value && value.trim()) result[key] = value;
  });
  return result;
}
function set_profile_subfolder(profile) {
  var folder = profile.destination_subfolder;
  $('#profile_subfolder').val(typeof folder === 'string' && folder.trim() ? folder : '').prop('readonly', false)
    .attr('placeholder', '비워두면 프로필명 사용 (예: ' + (profile.name || 'movies') + ')');
}
function profile_path_draft() {
  var draft = {name: $('#profile_name').val().trim(), destination_by_engine: modal_engine_destinations};
  var folder = $('#profile_subfolder').val();
  if (folder && folder.trim()) draft.destination_subfolder = folder;
  return draft;
}
function profile_path_preview(engineName) {
  var profile = profile_path_draft(), dest = ui_profile_destination(profile, engineName);
  var engine = current_downloaders.find(function (item) { return String(item.name).trim().toLowerCase() === String(engineName).trim().toLowerCase(); }) || {};
  var source, error = dest._path_error;
  try {
    if (engine.engine_type === 'pikpak') {
      var root = engine.download_root || '', folder = ui_profile_folder(profile);
      var sourceError = (root ? ui_relative_path_error(root) : '') || ui_relative_path_error(folder, true);
      if (sourceError) throw new Error(sourceError);
      source = root ? root + '/' + folder : folder;
    } else {
      source = !remote_destination_type(dest.type) && dest.type !== 'local' && dest.upload_path !== undefined ? dest.upload_path : ui_download_subpath(engine, profile);
    }
    error = error || ui_relative_path_error(source);
  } catch (exc) { error = exc.message; }
  if (error) return '<div class="text-warning small mt-2">' + queue_escape_html(error) + '</div>';
  var sourceRoot = engine.save_path || (engine.cd2_virtual_path ? '/' + engine.cd2_virtual_path.replace(/^\/+|\/+$/g, '') : '[엔진 저장 루트]');
  var sourcePath = sourceRoot.replace(/\/+$/, '') + '/' + source;
  if (engine.engine_type === 'pikpak') {
    sourcePath = (String(engine.remote_name || 'pikpak').trim() || 'pikpak') + ':' + source;
  } else if (engine.engine_type === 'cd2') {
    var virtualPath = (engine.cd2_virtual_path || '').trim().replace(/^\/+|\/+$/g, '');
    sourcePath = (String(engine.remote_name || '').trim() || 'cd2') + ':' + (virtualPath ? virtualPath + '/' : '') + source;
  }
  var diskRoot = $('#download_local_staging_path').length ? $('#download_local_staging_path').val() : '';
  diskRoot = diskRoot || configured_local_staging_root || '[로컬 스테이징 루트]';
  var rows = [
    ['다운로드 원본', sourcePath],
    ['로컬 스테이징', dest.type === 'remote_worker' ? '미사용 · 원격 워커' : diskRoot.replace(/\/+$/, '') + '/' + source + ' (사용 시)']
  ];
  if (remote_destination_type(dest.type)) {
    rows.push(['임시 업로드', dest.upload_path], ['최종 이동', dest.complete_path]);
  } else if (dest.type === 'rclone_move') {
    rows[1][1] = '미사용';
    rows.push(['최종 이동', dest.complete_path || '미설정']);
  } else if (dest.type === 'local') {
    if (engine.engine_type === 'cd2' && !String(dest.complete_path || dest.target_folder || '').trim()) {
      rows[1][1] = '미사용 · 115 원본 보존';
      rows.push(['완료', '115 클라우드 원본 위치에 보존']);
    } else {
      rows.push(['최종 이동', '로컬 파일 이동' + (dest.complete_path ? ': ' + dest.complete_path : '')]);
    }
  } else {
    rows.push(['이송 경로', '커스텀 핸들러의 경로 설정을 사용합니다.']);
  }
  return '<div class="small mt-2 text-break">' + rows.map(function (row) { return queue_escape_html(row[0]) + ': ' + queue_escape_html(row[1]); }).join('<br>') + '</div>';
}
$(document).on('change input', '#profile_subfolder, #profile_name, #download_local_staging_path', function () {
  $('#profile_subfolder').attr('placeholder', '비워두면 프로필명 사용 (예: ' + ($('#profile_name').val().trim() || 'movies') + ')');
  render_engine_destinations();
});

function ui_engine_destination(engineName) {
  var engine = current_downloaders.find(function (d) { return String(d.name).trim().toLowerCase() === String(engineName).trim().toLowerCase(); });
  return Object.assign({}, engine && engine.default_destination || {});
}
function ui_profile_destination(profile, engineName) {
  var base = ui_engine_destination(engineName);
  var key = Object.keys(profile.destination_by_engine || {}).find(function (key) { return key.trim().toLowerCase() === String(engineName).trim().toLowerCase(); });
  var override = (profile.destination_by_engine || {})[key] || {};
  if (typeof override === 'string') override = {type:override};
  if (Object.prototype.hasOwnProperty.call(override, 'type') && override.type !== base.type) base = {};
  var engine = current_downloaders.find(function (d) { return String(d.name).trim().toLowerCase() === String(engineName).trim().toLowerCase(); }) || {};
  return ui_resolve_destination_paths(Object.assign(base, override), engine, profile);
}
function profile_destination_draft(profile) {
  var result = {};
  (profile.priority_chain || []).forEach(function (engineName) {
    var key = Object.keys(profile.destination_by_engine || {}).find(function (key) { return key.trim().toLowerCase() === engineName.trim().toLowerCase(); });
    if (key) result[engineName] = typeof profile.destination_by_engine[key] === 'string'
      ? {type:profile.destination_by_engine[key]} : Object.assign({}, profile.destination_by_engine[key]);
  });
  return result;
}
function read_engine_default_destination() {
  var type = $('#engine_dest_type').val();
  var result = {type:type};
  var schema = available_transporter_schemas.find(function (s) { return s.transporter_id === type; });
  destination_form_fields(schema).forEach(function (field) {
    var el = $('#dest_field_' + field.name), value;
    if (field.type === 'radio') value = el.find('input:checked').val();
    else if (field.type === 'checkbox' && !field.allow_inherit) value = el.is(':checked');
    else value = el.val();
    if (field.allow_inherit) { if (value === '' || value == null) return; value = value === true || value === 'true'; }
    else if (field.type === 'number') value = Number(value);
    result[field.name] = value;
  });
  return result;
}

function update_engine_dest_type_dropdown(selected_type) {
  var select = $('#engine_dest_type');
  select.empty();
  select.append('<option value="">-- 기본 목적지 설정 필요 --</option>');
  if (selected_type && !available_transporter_schemas.some(function (s) { return s.transporter_id === selected_type; })) select.append('<option selected value="' + queue_escape_html(selected_type) + '">사용 불가: ' + queue_escape_html(selected_type) + '</option>');
  if (!available_transporter_schemas || available_transporter_schemas.length === 0) {
    select.append('<option value="">-- 등록된 이송 핸들러 없음 --</option>');
    return;
  }
  for (var i = 0; i < available_transporter_schemas.length; i++) {
    var s = available_transporter_schemas[i];
    var isSel = (s.transporter_id === selected_type) ? 'selected' : '';
    select.append('<option value="' + s.transporter_id + '" ' + isSel + '>' + s.transporter_name + ' (' + s.transporter_id + ')</option>');
  }
}

function normalize_profile_transfer_config(values) {
  var result = Object.assign({}, values || {});
  var modes = {direct: [false, false], rotation: [true, false], impersonate: [true, true]};
  var mode = modes[result.gdrive_mode];
  if (mode) {
    if (result.use_gdrive_pool == null) result.use_gdrive_pool = mode[0];
    if (result.use_impersonate == null) result.use_impersonate = mode[1];
    delete result.gdrive_mode;
  }
  return result;
}

function profile_field_value(field, values) {
  values = normalize_profile_transfer_config(values);
  var value = values[field.name];
  if (field.allow_inherit) {
    return value === undefined || value === null || value === '' ? '' : (/^(true|on|1)$/i.test(String(value)) ? 'true' : 'false');
  }
  return value === undefined || value === null ? (field.default !== undefined ? field.default : '') : value;
}

function profile_radio_html(field, id, value, attributes) {
  var html = '<div id="' + id + '" class="d-flex flex-wrap">';
  (field.options || []).forEach(function (option, index) {
    html += '<label class="form-check form-check-inline mb-1" for="' + id + '_' + index + '">' +
      '<input type="radio" class="form-check-input ' + (attributes ? 'profile-engine-dest-field' : '') + '"' +
      ' id="' + id + '_' + index + '" name="' + id + '" value="' + option.value + '"' +
      (String(value) === option.value ? ' checked' : '') + (field.allow_inherit ? ' data-inherit-boolean="true"' : '') + (attributes || '') + '>' +
      '<span class="form-check-label">' + option.label + '</span></label>';
  });
  return html + '</div>';
}

function profile_boolean_options(value) {
  return [{value: '', label: '상위 설정 사용'}, {value: 'true', label: '사용'}, {value: 'false', label: '사용 안 함'}].map(function (option) {
    return '<option value="' + option.value + '"' + (String(value) === option.value ? ' selected' : '') + '>' + option.label + '</option>';
  }).join('');
}

function profile_pool_enabled(values, inherited) {
  if (values && values.type === 'gdrive_rotation') return true;
  var value = profile_field_value({name: 'use_gdrive_pool', allow_inherit: true}, values);
  return value === '' ? inherited : value === 'true';
}

function profile_inherited_pool(engineName) {
  var enabled = $('#download_use_gdrive_pool').is(':checked');
  var engine = current_downloaders.find(function (d) {
    return String(d.name).toLowerCase() === String(engineName || '').toLowerCase();
  });
  enabled = profile_pool_enabled(engine, enabled);
  return profile_pool_enabled(modal_profile_settings, enabled);
}

function profile_destination_pool(engineName) {
  var dest = ui_profile_destination({priority_chain:modal_profile_chain, destination_by_engine:modal_engine_destinations}, engineName);
  return profile_pool_enabled(dest, profile_inherited_pool(engineName));
}

function toggle_profile_impersonation() {
  var engine = current_downloaders.find(function (d) { return d.name === $('#dl_name').val(); }) || {};
  var values = read_engine_default_destination();
  $('#engine_dynamic_dest_fields .dest-field-row-use_impersonate').toggle(profile_pool_enabled(values,
    profile_pool_enabled(engine, $('#download_use_gdrive_pool').is(':checked'))));
}

$(document).on('change', '#dest_field_use_gdrive_pool input', toggle_profile_impersonation);

function render_dynamic_dest_fields(transporter_id, current_values) {
  var container = $('#engine_dynamic_dest_fields');
  container.empty();

  var schemaObj = available_transporter_schemas.find(function (s) { return s.transporter_id === transporter_id; });
  if (!schemaObj || !schemaObj.config_schema || schemaObj.config_schema.length === 0) {
    container.html('<div class="text-warning small p-2 text-center">' + (!schemaObj ? '목적지 미설정 또는 이송 핸들러를 찾을 수 없습니다.' : '별도 세부 설정 항목이 없습니다.') + '</div>');
    return;
  }

  var html = '<hr><h6 class="text-info text-center font-weight-bold mb-3"><i class="fa fa-folder-open mr-1"></i>' + schemaObj.transporter_name + ' 세부 설정</h6>';
  var fields = destination_form_fields(schemaObj);

  for (var i = 0; i < fields.length; i++) {
    var f = fields[i];
    var val = profile_field_value(f, current_values);
    var ph = f.placeholder || '';
    var descHtml = f.desc ? '<small class="form-text text-muted">' + f.desc + '</small>' : '';

    html += '<div class="form-group row mb-2 dest-field-row-' + f.name + '">';
    html += '  <label class="col-sm-3 col-form-label text-right font-weight-bold">' + (f.depends_on ? '↳ ' : '') + f.label + '</label>';
    html += '  <div class="col-sm-9' + (f.depends_on ? ' border-left pl-3' : '') + '">';

    if (f.type === 'radio') {
      html += profile_radio_html(f, 'dest_field_' + f.name, val);
    } else if (f.allow_inherit && f.type === 'checkbox') {
      html += '<select id="dest_field_' + f.name + '" class="form-control form-control-sm">' + profile_boolean_options(val) + '</select>';
    } else if (f.type === 'checkbox') {
      var isChk = (val === true || val === 'true' || val === 'On' || val === 'on') ? 'checked' : '';
      html += '    <div><input type="checkbox" id="dest_field_' + f.name + '" data-toggle="toggle" data-on="On" data-off="Off" data-size="small" ' + isChk + '></div>';
    } else if (f.type === 'number') {
      html += '    <input type="number" id="dest_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '">';
    } else if (f.type === 'password') {
      html += '    <input type="password" id="dest_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '">';
    } else {
      html += '    <input type="text" id="dest_field_' + f.name + '" class="form-control form-control-sm" value="' + queue_escape_html(val) + '" placeholder="' + ph + '">';
    }

    html += descHtml;
    html += '  </div>';
    html += '</div>';
  }
  container.html(html);
  toggle_profile_impersonation();

  try {
    container.find('input[data-toggle="toggle"]').bootstrapToggle();
  } catch (err) {}


}

$('#engine_dest_type').change(function () { render_dynamic_dest_fields($(this).val(), {}); });

function render_profiles(data) {
  var tbody = $('#profile_list_tbody');
  if (!tbody.length) return;
  if (!data || data.length === 0) {
    tbody.html('<tr><td colspan="5" class="py-4 text-muted">등록된 다운로드 프로필이 없습니다.</td></tr>');
    return;
  }
  var str = '';
  for (var i = 0; i < data.length; i++) {
    var p = data[i];
    var feedsHtml = (p.feeds || []).map(function (f) { return '<span class="badge badge-info mr-1">' + f + '</span>'; }).join('');
    var chainHtml = (p.priority_chain || []).map(function (c, idx) {
      return '<span class="badge badge-secondary mr-1">' + (idx + 1) + '. ' + c + '</span>';
    }).join(' <i class="fa fa-arrow-right text-muted small mr-1"></i> ');

    var destInfo = '<small>' + '엔진 기본값 상속' + '</small>';
    (p.priority_chain || []).forEach(function (engineName) {
      var dest = ui_profile_destination(p, engineName);
      destInfo += '<br><span class="badge badge-dark">' + queue_escape_html(engineName) + ' → ' + queue_escape_html(dest.type || '미설정') + '</span>';
      if (dest.complete_path) destInfo += '<br><small class="text-muted">' + queue_escape_html(dest.complete_path) + '</small>';
    });

    str += '<tr>';
    str += '  <td class="font-weight-bold">' + p.name + '</td>';
    str += '  <td>' + feedsHtml + '</td>';
    str += '  <td>' + chainHtml + '</td>';
    str += '  <td>' + destInfo + '</td>';
    str += '  <td>';
    str += '    <div class="btn-group btn-group-sm">';
    str += '      <button type="button" class="btn btn-primary text-white edit_profile_btn" data-index="' + i + '">수정</button>';
    str += '      <button type="button" class="btn btn-danger text-white delete_profile_btn" data-name="' + p.name + '">삭제</button>';
    str += '    </div>';
    str += '  </td>';
    str += '</tr>';
  }
  tbody.html(str);
}

function update_profile_modal_dropdowns() {
  var feedSelect = $('#profile_feed_select');
  feedSelect.empty();
  if (available_feeds && available_feeds.length > 0) {
    for (var i = 0; i < available_feeds.length; i++) {
      var fname = available_feeds[i].name || available_feeds[i];
      feedSelect.append('<option value="' + fname + '">' + fname + '</option>');
    }
  } else {
    feedSelect.append('<option value="">-- 등록된 피드 없음 --</option>');
  }

  var engineSelect = $('#profile_engine_select');
  engineSelect.empty();
  if (current_downloaders && current_downloaders.length > 0) {
    for (var j = 0; j < current_downloaders.length; j++) {
      var d = current_downloaders[j];
      engineSelect.append('<option value="' + d.name + '">' + d.name + ' (' + d.engine_type + ')</option>');
    }
  } else {
    engineSelect.append('<option value="">-- 등록된 다운로더 엔진 없음 --</option>');
  }
}

function render_selected_feeds() {
  var container = $('#profile_selected_feeds_container');
  container.empty();
  if (!modal_profile_feeds || modal_profile_feeds.length === 0) {
    container.html('<span class="text-muted small">선택된 피드가 없습니다.</span>');
    return;
  }
  for (var i = 0; i < modal_profile_feeds.length; i++) {
    var f = modal_profile_feeds[i];
    var badgeClass = (f === '*') ? 'badge-warning' : 'badge-info';
    var badgeHtml = $(
      '<span class="badge ' + badgeClass + ' mr-2 mb-1 p-2 font-weight-normal" style="font-size: 0.85rem;">' +
      f + ' <a href="#" class="text-white ml-1 remove-profile-feed-btn" data-feed="' + f + '">&times;</a></span>'
    );
    container.append(badgeHtml);
  }
}

function render_chain_table() {
  var tbody = $('#profile_chain_table_tbody');
  tbody.empty();
  if (!modal_profile_chain || modal_profile_chain.length === 0) {
    tbody.html('<tr><td colspan="3" class="text-muted py-2">등록된 다운로더 엔진이 없습니다.</td></tr>');
    return;
  }
  for (var i = 0; i < modal_profile_chain.length; i++) {
    var engine = modal_profile_chain[i];
    var str = '<tr>';
    str += '  <td class="font-weight-bold">' + (i + 1) + '순위</td>';
    str += '  <td class="text-left font-weight-bold text-primary">' + engine + '</td>';
    str += '  <td>';
    str += '    <div class="btn-group btn-group-sm">';
    str += '      <button type="button" class="btn btn-xs btn-secondary text-white chain-move-btn" data-dir="up" data-index="' + i + '" ' + (i === 0 ? 'disabled' : '') + '>▲</button>';
    str += '      <button type="button" class="btn btn-xs btn-secondary text-white chain-move-btn" data-dir="down" data-index="' + i + '" ' + (i === modal_profile_chain.length - 1 ? 'disabled' : '') + '>▼</button>';
    str += '      <button type="button" class="btn btn-xs btn-danger text-white chain-remove-btn" data-index="' + i + '">제외</button>';
    str += '    </div>';
    str += '  </td>';
    str += '</tr>';
    tbody.append(str);
  }
  render_engine_destinations();
}

function render_engine_destinations() {
  toggle_profile_impersonation();
  var container = $('#profile_engine_destinations');
  if (!container.length) return;
  container.empty();
  if (!modal_profile_chain || modal_profile_chain.length === 0) {
    container.html('<span class="text-muted small">우선순위 엔진을 먼저 추가하세요.</span>');
    return;
  }

  var html = '<div class="table-responsive border rounded"><table class="table table-sm mb-0">' +
    '<thead class="thead-light"><tr><th style="min-width: 80px; white-space: nowrap;">엔진</th><th>목적지 유형 및 세부 설정</th></tr></thead><tbody>';
  for (var i = 0; i < modal_profile_chain.length; i++) {
    var engineName = modal_profile_chain[i];
    var selectedConfig = modal_engine_destinations[engineName] || {};
    if (typeof selectedConfig === 'string') selectedConfig = { type: selectedConfig };
    selectedConfig = normalize_profile_transfer_config(selectedConfig);
    if (modal_engine_destinations[engineName]) modal_engine_destinations[engineName] = selectedConfig;
    var base = ui_engine_destination(engineName);
    var selected = selectedConfig.type || (modal_engine_destinations[engineName] ? base.type : '') || '';
    var fieldPrefix = 'dest_override_' + i + '_' + String(engineName).replace(/[^a-zA-Z0-9_-]/g, '_');
    html += '<tr><td class="font-weight-bold" style="min-width: 80px; white-space: nowrap;">' + engineName + '</td><td>' +
      '<select class="form-control form-control-sm profile-engine-dest-select" data-engine="' + engineName + '">';
    html += '<option value="">엔진 기본 목적지 사용(자동 상속)</option>';
    if (selected && !available_transporter_schemas.some(function (s) { return s.transporter_id === selected; })) html += '<option selected value="' + queue_escape_html(selected) + '">사용 불가: ' + queue_escape_html(selected) + '</option>';
    for (var j = 0; j < available_transporter_schemas.length; j++) {
      var schema = available_transporter_schemas[j];
      html += '<option value="' + schema.transporter_id + '"' +
        (schema.transporter_id === selected ? ' selected' : '') + '>' +
        schema.transporter_name + ' (' + schema.transporter_id + ')</option>';
    }
    html += '</select><small class="form-text text-muted">엔진 기본값: ' + queue_escape_html(base.type || '미설정 · 엔진에서 먼저 설정해주세요') + '</small>';
    if (selected) {
        var selectedSchema = available_transporter_schemas.find(function (schema) {
          return schema.transporter_id === selected;
        });
        if (selectedSchema && selectedSchema.config_schema) {
          html += '<div class="mt-2 pl-2 border-left">';
          var fields = destination_form_fields(selectedSchema);
          for (var k = 0; k < fields.length; k++) {
            var f = fields[k];
            var value = profile_field_value(f, selectedConfig);
            var inputId = fieldPrefix + '_' + f.name;
            var hidden = f.depends_on === 'use_gdrive_pool' && !profile_pool_enabled(selectedConfig, profile_destination_pool(engineName));
            html += '<div class="form-group mb-1' + (f.depends_on ? ' pl-3 border-left' : '') + '"' + (hidden ? ' style="display:none"' : '') + '>';
            html += '<label class="small mb-1">' + (f.depends_on ? '↳ ' : '') + f.label + '</label>';
            if (f.type === 'radio') {
              html += profile_radio_html(f, inputId, value, ' data-engine="' + engineName + '" data-field="' + f.name + '"');
            } else if (f.allow_inherit && f.type === 'checkbox') {
              html += '<select class="form-control form-control-sm profile-engine-dest-field" id="' + inputId + '" data-engine="' + engineName + '" data-field="' + f.name + '" data-inherit-boolean="true">' + profile_boolean_options(value) + '</select>';
            } else if (f.type === 'checkbox') {
              var checked = (value === true || value === 'true' || value === 'On' || value === 'on') ? ' checked' : '';
              html += '<div><input type="checkbox" class="profile-engine-dest-field" id="' + inputId + '" data-engine="' + engineName + '" data-field="' + f.name + '"' + checked + '></div>';
            } else {
              html += '<input type="' + (f.type === 'number' ? 'number' : f.type === 'password' ? 'password' : 'text') + '" class="form-control form-control-sm profile-engine-dest-field" id="' + inputId + '" data-engine="' + engineName + '" data-field="' + f.name + '" value="' + queue_escape_html(value) + '" placeholder="' + (f.placeholder || '') + '">';
            }
            if (f.desc) html += '<small class="form-text text-muted">' + f.desc + '</small>';
            html += '</div>';
          }
          html += '</div>';
        }
    }
    html += profile_path_preview(engineName) + '</td></tr>';
  }
  html += '</tbody></table></div>';
  container.html(html);
}

$(document).on('change', '.profile-engine-dest-select', function () {
  var engineName = $(this).data('engine');
  var value = $(this).val();
  if (value) modal_engine_destinations[engineName] = { type: value };
  else delete modal_engine_destinations[engineName];
  render_engine_destinations();
});

$(document).on('change input', '.profile-engine-dest-field', function () {
  var engineName = $(this).data('engine');
  var fieldName = $(this).data('field');
  if (!modal_engine_destinations[engineName]) return;
  var value = $(this).is(':checkbox') ? $(this).is(':checked') : $(this).val();
  if ($(this).attr('type') === 'number' && value !== '') value = Number(value);
  if ($(this).is('[data-inherit-boolean]')) value = value === '' ? undefined : value === 'true';
  if ($(this).is(':radio') && value === '') value = undefined;
  if (value === undefined) {
    delete modal_engine_destinations[engineName][fieldName];
  } else {
    modal_engine_destinations[engineName][fieldName] = value;
  }
  if (fieldName === 'use_gdrive_pool') render_engine_destinations();
});

$(document).on('click', '#btn_add_profile_feed', function (e) {
  e.preventDefault();
  var sel = $('#profile_feed_select').val();
  if (!sel) return;
  if (modal_profile_feeds.indexOf(sel) !== -1) {
    notify('이미 목록에 포함된 피드입니다.', 'warning');
    return;
  }
  modal_profile_feeds.push(sel);
  render_selected_feeds();
});

$(document).on('click', '#btn_add_all_feed', function (e) {
  e.preventDefault();
  if (modal_profile_feeds.indexOf('*') !== -1) return;
  modal_profile_feeds.push('*');
  render_selected_feeds();
});

$(document).on('click', '.remove-profile-feed-btn', function (e) {
  e.preventDefault();
  var target = $(this).data('feed');
  modal_profile_feeds = modal_profile_feeds.filter(function (f) { return f !== target; });
  render_selected_feeds();
});

$(document).on('click', '#btn_add_profile_engine', function (e) {
  e.preventDefault();
  var eng = $('#profile_engine_select').val();
  if (!eng) return;
  if (modal_profile_chain.indexOf(eng) !== -1) {
    notify('이미 체인에 포함된 다운로더입니다.', 'warning');
    return;
  }
  modal_profile_chain.push(eng);
  render_chain_table();
});

$(document).on('click', '.chain-move-btn', function (e) {
  e.preventDefault();
  var idx = parseInt($(this).data('index'));
  var dir = $(this).data('dir');
  if (dir === 'up' && idx > 0) {
    var temp = modal_profile_chain[idx - 1];
    modal_profile_chain[idx - 1] = modal_profile_chain[idx];
    modal_profile_chain[idx] = temp;
  } else if (dir === 'down' && idx < modal_profile_chain.length - 1) {
    var temp2 = modal_profile_chain[idx + 1];
    modal_profile_chain[idx + 1] = modal_profile_chain[idx];
    modal_profile_chain[idx] = temp2;
  }
  render_chain_table();
});

$(document).on('click', '.chain-remove-btn', function (e) {
  e.preventDefault();
  var idx = parseInt($(this).data('index'));
  modal_profile_chain.splice(idx, 1);
  render_chain_table();
});

$(document).on('click', '#profile_add_btn', function (e) {
  e.preventDefault();
  $('#profile_modal_title').text('다운로드 프로필 추가');
  $('#profile_mode').val('add');
  $('#profile_name').val('').prop('readonly', false);
  $('#profile_sync_hours').val('');
  $('#profile_append_hash_on_conflict').prop('checked', true);
  modal_profile_settings = {};
  set_profile_subfolder({});

  $('#profile_destination_notice').text('엔진 기본 목적지를 자동 상속합니다. 필요한 엔진에만 오버라이드를 지정하세요.');
  modal_profile_feeds = ['*'];
  modal_profile_chain = [];
  modal_engine_destinations = {};

  update_profile_modal_dropdowns();
  render_selected_feeds();
  render_chain_table();
  $('#profile_modal').modal('show');
});

$(document).on('click', '.edit_profile_btn', function (e) {
  e.preventDefault();
  var idx = $(this).data('index');
  var p = current_profiles[idx];
  modal_profile_settings = p;

  $('#profile_modal_title').text('다운로드 프로필 수정: ' + p.name);
  $('#profile_mode').val('edit');
  $('#profile_name').val(p.name).prop('readonly', true);
  set_profile_subfolder(p);
  var rawHours = (p.sync_hours !== undefined && p.sync_hours !== null) ? p.sync_hours : (p.sync_days ? p.sync_days * 24 : '');
  $('#profile_sync_hours').val(rawHours);
  $('#profile_append_hash_on_conflict').prop('checked', p.append_hash_on_conflict !== false);

  modal_profile_feeds = (p.feeds && p.feeds.length > 0) ? JSON.parse(JSON.stringify(p.feeds)) : ['*'];
  modal_profile_chain = (p.priority_chain || []).slice();
  modal_engine_destinations = profile_destination_draft(p);
  $('#profile_destination_notice').text('엔진 기본 목적지와 엔진별 오버라이드만 적용합니다. 기본값이 미설정이면 다운로더 엔진에서 먼저 설정해주세요.');

  update_profile_modal_dropdowns();
  render_selected_feeds();
  render_chain_table();
  $('#profile_modal').modal('show');
});

$(document).on('click', '#profile_save_btn', function (e) {
  e.preventDefault();
  var name = $('#profile_name').val().trim();
  if (!name) { notify('프로필명을 입력하세요.', 'warning'); return; }

  if (!modal_profile_feeds || modal_profile_feeds.length === 0) {
    notify('적어도 하나 이상의 피드를 선택하세요 (*는 전체 대상).', 'warning');
    return;
  }
  if (!modal_profile_chain || modal_profile_chain.length === 0) {
    notify('우선순위 체인에 다운로더 엔진을 1개 이상 추가하세요.', 'warning');
    return;
  }

  var profile_obj = {
    name: name,
    sync_hours: $('#profile_sync_hours').val().trim() !== '' ? parseInt($('#profile_sync_hours').val().trim(), 10) : '',
    feeds: modal_profile_feeds,
    priority_chain: modal_profile_chain,
    append_hash_on_conflict: $('#profile_append_hash_on_conflict').is(':checked'),
    destination_by_engine: modal_profile_chain.filter(function (engineName) { return !!modal_engine_destinations[engineName]; }).reduce(function (result, engineName) {
      var values = Object.assign({}, modal_engine_destinations[engineName]);
      if (remote_destination_type(values.type || ui_engine_destination(engineName).type)) { delete values.upload_path; delete values.complete_path; delete values.staging_path; }
      result[engineName] = values;
      return result;
    }, {})
  };

  var folder = $('#profile_subfolder').val();
  if (folder && folder.trim()) profile_obj.destination_subfolder = folder;
  var folderError = ui_relative_path_error(Object.prototype.hasOwnProperty.call(profile_obj, 'destination_subfolder') ? profile_obj.destination_subfolder : name, true);
  if (folderError) { notify(folderError, 'warning'); return; }
  for (var engineName of modal_profile_chain) {
    var destination = ui_profile_destination(profile_obj, engineName);
    if (destination._path_error) { notify(destination._path_error, 'warning'); return; }
  }
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/save_profile',
    type: 'POST',
    data: { profile_json: JSON.stringify(profile_obj) },
    dataType: 'json',
    success: function (data) {
      if (data.ret !== 'success' && data.ret !== 'success_update') { notify(data.ret || '목적지 설정을 확인해주세요.', 'warning'); return; }
      notify('프로필이 저장되었습니다.', 'success');
      $('#profile_modal').modal('hide');
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_profiles = data.profiles || [];
      render_profiles(current_profiles);
    }
  });
});

$(document).on('click', '.delete_profile_btn', function (e) {
  e.preventDefault();
  var target_name = $(this).data('name');
  if (!confirm('[' + target_name + '] 프로필을 삭제하시겠습니까?')) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/delete_profile',
    type: 'POST',
    data: { name: target_name },
    dataType: 'json',
    success: function (data) {
      notify('삭제되었습니다.', 'success');
      if (data.upload_roots) configured_upload_roots = data.upload_roots;
      if (data.local_staging_root) configured_local_staging_root = data.local_staging_root;
      current_profiles = data.profiles || [];
      render_profiles(current_profiles);
    }
  });
});

function render_accounts(accounts, stats) {
  var tbody = $('#gdrive_account_list_tbody');
  if (!tbody.length) return;
  if (stats) {
    $('#gdrive_stat_total_24h').text(format_bytes(stats.total_usage_24h || 0));
    $('#gdrive_stat_account_total').text(format_bytes(stats.account_total_usage || 0));
  }
  if (!accounts || accounts.length === 0) {
    tbody.html('<tr><td colspan="5" class="py-4 text-muted">등록된 구글 드라이브 계정이 없습니다.</td></tr>');
    return;
  }
  var usageMap = stats.usage_24h || {};
  var blockedMap = stats.blocked_remains || {};

  var str = '';
  for (var i = 0; i < accounts.length; i++) {
    var acc = accounts[i];
    var uname = acc.username;
    var bytes = usageMap[uname] || 0;
    var mb = (bytes / (1024 * 1024)).toFixed(1);
    var gb = (bytes / (1024 * 1024 * 1024)).toFixed(2);
    var remoteDisplay = acc.remote_name ? '<code>' + acc.remote_name + '</code>' : '<span class="text-muted small">기본 리모트 사용</span>';

    var blockBadge = '';
    if (blockedMap[uname]) {
      var remainH = (blockedMap[uname] / 3600).toFixed(1);
      blockBadge = ' <span class="badge badge-danger">차단 (' + remainH + 'h 남음)</span>';
    } else {
      blockBadge = ' <span class="badge badge-success">정상</span>';
    }

    str += '<tr>';
    str += '  <td class="font-weight-bold text-left">' + uname + blockBadge + '</td>';
    str += '  <td><code>' + (acc.mydrive_rclone_id || '-') + '</code></td>';
    str += '  <td>' + remoteDisplay + '</td>';
    str += '  <td>' + gb + ' GB (' + mb + ' MB)</td>';
    str += '  <td>';
    str += '    <div class="btn-group btn-group-sm">';
    str += '      <button type="button" class="btn btn-xs btn-primary text-white edit_acc_btn mr-1" data-index="' + i + '">수정</button>';
    str += '      <button type="button" class="btn btn-xs btn-danger text-white remove_acc_btn" data-index="' + i + '">제외</button>';
    str += '    </div>';
    str += '  </td>';
    str += '</tr>';
  }
  tbody.html(str);
}

$(document).on('click', '#gdrive_account_add_btn', function (e) {
  e.preventDefault();
  $('#modal_acc_index').val('-1');
  $('#gdrive_account_modal_title').text('구글 드라이브 계정 추가');
  $('#modal_acc_username').val('');
  $('#modal_acc_mydrive_id').val('');
  $('#modal_acc_remote_name').val('');
  $('#gdrive_account_modal').modal('show');
});

$(document).on('click', '.edit_acc_btn', function (e) {
  e.preventDefault();
  var idx = parseInt($(this).data('index'));
  var acc = current_accounts[idx];
  if (!acc) return;

  $('#modal_acc_index').val(idx);
  $('#gdrive_account_modal_title').text('구글 드라이브 계정 수정: ' + acc.username);
  $('#modal_acc_username').val(acc.username || '');
  $('#modal_acc_mydrive_id').val(acc.mydrive_rclone_id || '');
  $('#modal_acc_remote_name').val(acc.remote_name || '');
  $('#gdrive_account_modal').modal('show');
});

$(document).on('click', '#gdrive_account_save_btn', function (e) {
  e.preventDefault();
  var idx = parseInt($('#modal_acc_index').val());
  var uname = $('#modal_acc_username').val().trim();
  var mydrive_id = $('#modal_acc_mydrive_id').val().trim();
  var rname = $('#modal_acc_remote_name').val().trim();

  if (!uname) { notify('계정 식별자를 입력하세요.', 'warning'); return; }
  if (!mydrive_id) { notify('내 드라이브 폴더 ID를 입력하세요.', 'warning'); return; }

  if (idx >= 0 && idx < current_accounts.length) {
    current_accounts[idx].username = uname;
    current_accounts[idx].mydrive_rclone_id = mydrive_id;
    if (rname) current_accounts[idx].remote_name = rname;
    else delete current_accounts[idx].remote_name;
  }

  var newAcc = {
    username: uname,
    mydrive_rclone_id: mydrive_id
  };
  if (rname) newAcc.remote_name = rname;

  if (idx >= 0 && idx < current_accounts.length) {
    current_accounts[idx] = newAcc;
  } else {
    var exists = current_accounts.some(function (acc) {
      return acc.username === uname;
    });
    if (exists) {
      notify('이미 등록된 계정 식별자입니다.', 'warning');
      return;
    }
    current_accounts.push(newAcc);
  }

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/save_accounts',
    type: 'POST',
    data: { accounts_json: JSON.stringify(current_accounts) },
    dataType: 'json',
    success: function (data) {
      notify(idx >= 0 ? '계정 정보가 수정되었습니다.' : '신규 계정이 등록되었습니다.', 'success');
      $('#gdrive_account_modal').modal('hide');
      current_accounts = data.accounts || [];
      render_accounts(current_accounts, {});
    }
  });
});

$(document).on('click', '#gdrive_batch_modal_btn', function (e) {
  e.preventDefault();
  $('#gdrive_batch_textarea').val('');
  $('#gdrive_batch_modal').modal('show');
});

$(document).on('click', '#gdrive_batch_save_btn', function (e) {
  e.preventDefault();
  var text = $('#gdrive_batch_textarea').val().trim();
  if (!text) { notify('입력된 계정 정보가 없습니다.', 'warning'); return; }

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/batch_add_accounts',
    type: 'POST',
    data: { batch_text: text },
    dataType: 'json',
    success: function (data) {
      notify(data.added_count + '개 계정이 등록되었습니다.', 'success');
      $('#gdrive_batch_modal').modal('hide');
      current_accounts = data.accounts || [];
      render_accounts(current_accounts, {});
    }
  });
});

$(document).on('click', '.remove_acc_btn', function (e) {
  e.preventDefault();
  var idx = $(this).data('index');
  var acc = current_accounts[idx];
  var accName = acc ? acc.username : '해당';
  if (!confirm('[' + accName + '] 계정을 제외하시겠습니까?')) return;

  current_accounts.splice(idx, 1);
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/save_accounts',
    type: 'POST',
    data: { accounts_json: JSON.stringify(current_accounts) },
    dataType: 'json',
    success: function (data) {
      notify('계정이 삭제되었습니다.', 'info');
      current_accounts = data.accounts || [];
      render_accounts(current_accounts, {});
    }
  });
});

$(document).on('click', '#gdrive_reset_blocks_btn', function (e) {
  e.preventDefault();
  if (!confirm('모든 구글 드라이브 계정의 차단 상태를 즉시 해제하시겠습니까?')) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/reset_blocked_accounts',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      notify('모든 계정 차단이 해제되었습니다.', 'success');
      render_accounts(current_accounts, data.stats || {});
    }
  });
});

$(document).on('click', '#history_import_modal_btn', function (e) {
  e.preventDefault();
  $('#import_text_content').val('');
  $('#history_import_modal').modal('show');
});

$(document).on('click', '#btn_run_import_text', function (e) {
  e.preventDefault();
  var text = $('#import_text_content').val().trim();
  if (!text) { notify('임포트할 마그넷 목록을 입력하세요.', 'warning'); return; }
  notify('마그넷 목록 임포트 중...', 'info');

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/import_history_text',
    type: 'POST',
    data: { import_text: text },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('이력 등록 완료: ' + data.added + '건 추가 (중복 ' + data.skipped + '건 스킵)', 'success');
        $('#history_import_modal').modal('hide');
      } else {
        notify(data.msg || '임포트 실패', 'danger');
      }
    }
  });
});

$(document).on('click', '#btn_run_import_db', function (e) {
  e.preventDefault();
  var dbPath = $('#import_db_path').val().trim();
  if (!dbPath) { notify('SQLite DB 파일 경로를 입력하세요.', 'warning'); return; }

  var formData = {
    db_path: dbPath,
    table_name: $('#import_table_name').val().trim(),
    magnet_col: $('#import_magnet_col').val().trim(),
    title_col: $('#import_title_col').val().trim(),
    file_name_col: $('#import_file_name_col').val().trim(),
    where_clause: $('#import_where_clause').val().trim()
  };

  notify('DB 이력 흡수 중...', 'info');
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/import_history_db',
    type: 'POST',
    data: formData,
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('DB 이력 흡수 완료: 총 ' + data.added + '건 완료 등록 (중복 ' + data.skipped + '건 스킵)', 'success');
        $('#history_import_modal').modal('hide');
      } else {
        notify('DB 임포트 실패: ' + (data.msg || '오류'), 'danger');
      }
    }
  });
});

$(document).on('click', '#transporter_script_manage_btn', function (e) {
  e.preventDefault();
  load_transporter_script_list();
  $('#transporter_script_modal').modal('show');
  setTimeout(function () { if (dl_trans_editor) dl_trans_editor.resize(); }, 200);
});

function load_transporter_script_list(selected_name) {
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/transporter_script_list',
    type: 'POST',
    dataType: 'json',
    success: function (data) {
      var files = data.files || [];
      var select = $('#transporter_script_select');
      select.empty();
      select.append('<option value="">-- 파일 선택 --</option>');
      for (var i = 0; i < files.length; i++) {
        var isSel = (files[i] === selected_name) ? 'selected' : '';
        select.append('<option value="' + files[i] + '" ' + isSel + '>' + files[i] + '</option>');
      }
      if (selected_name) {
        select.val(selected_name).trigger('change');
      } else if (files.length > 0) {
        select.val(files[0]).trigger('change');
      }
    }
  });
}

$(document).on('change', '#transporter_script_select', function () {
  var filename = $(this).val();
  if (!filename) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/transporter_script_read',
    type: 'POST',
    data: { filename: filename },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        $('#transporter_script_name').val(data.filename);
        $('#transporter_script_code').val(data.content);
        if (dl_trans_editor) dl_trans_editor.setValue(data.content, -1);
        $('#transporter_script_status').text('불러오기 완료');
      } else {
        notify('파일 로드 실패: ' + (data.log || data.ret), 'warning');
      }
    }
  });
});

$(document).on('click', '#transporter_script_new_btn', function (e) {
  e.preventDefault();
  $('#transporter_script_select').val('');
  $('#transporter_script_name').val('trans_new.py');
  $('#transporter_script_code').val(TRANSPORTER_SKELETON);
  if (dl_trans_editor) dl_trans_editor.setValue(TRANSPORTER_SKELETON, -1);
  $('#transporter_script_status').text('새 이송 템플릿 로드');
});

$(document).on('click', '#transporter_script_save_btn', function (e) {
  e.preventDefault();
  var filename = $('#transporter_script_name').val().trim();
  var content = dl_trans_editor ? dl_trans_editor.getValue() : $('#transporter_script_code').val();
  if (!filename) { notify('파일명을 입력하세요.', 'warning'); return; }

  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/transporter_script_save',
    type: 'POST',
    data: { filename: filename, content: content },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('이송 스크립트가 저장되었습니다.', 'success');
        $('#transporter_script_status').text('저장 완료 (' + filename + ')');
        load_transporter_script_list(data.filename);
        available_transporter_schemas = data.transporter_schemas || [];
        update_engine_dest_type_dropdown();
      } else {
        notify('저장 실패: ' + (data.log || data.ret), 'danger');
      }
    }
  });
});

$(document).on('click', '#transporter_script_delete_btn', function (e) {
  e.preventDefault();
  var filename = $('#transporter_script_name').val().trim();
  if (!filename) return;
  if (!confirm('[' + filename + '] 이송 스크립트를 삭제하시겠습니까?')) return;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/transporter_script_delete',
    type: 'POST',
    data: { filename: filename },
    dataType: 'json',
    success: function (data) {
      if (data.ret === 'success') {
        notify('삭제되었습니다.', 'success');
        load_transporter_script_list();
      } else {
        notify('삭제 실패', 'danger');
      }
    }
  });
});

// 차단 이력은 다운로드 행과 독립적으로 조회하고 관리한다.
var blacklistPage = 1;
$(document).on('click', '.block_orphan_btn', function() {
  if (!confirm('이 원격 작업을 즉시 중단하고 콘텐츠를 차단하시겠습니까?')) return;
  var button = $(this);
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/block_orphan', type: 'POST', dataType: 'json',
    data: {task_id: button.data('task-id'), engine_name: button.data('engine'), hash: button.data('hash'), title: button.data('title')},
    success: function(data) {
      notify(data.msg || '처리 완료', data.ret === 'success' ? 'info' : 'warning');
      if (data.ret === 'success') request_active_queue();
    }
  });
});
function request_blacklist() {
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/blacklist_list',
    type: 'POST', data: {page: blacklistPage}, dataType: 'json', global: false,
    success: function(data) {
      if (data.ret !== 'success') { notify(data.msg || '차단 목록 조회 실패', 'warning'); return; }
      var rows = $('#download_blacklist_rows').empty();
      if (!data.list.length) rows.text('차단된 콘텐츠가 없습니다.');
      data.list.forEach(function(it) {
        var row = $('<div class="border-bottom py-2"></div>');
        $('<div class="font-weight-bold"></div>').text(it.title || '(제목 없음)').appendTo(row);
        $('<div class="small text-muted"></div>').text(it.pending ? (it.error ? '정리 실패: ' + it.error : '임시 파일 정리 중/대기') : '임시 파일 정리 완료').appendTo(row);
        $('<button type="button" class="btn btn-sm btn-outline-danger mt-1 blacklist_action_btn"></button>')
          .text(it.pending ? '정리 재시도' : '차단 해제').attr('data-key', it.key)
          .attr('data-action', it.pending ? 'cleanup' : 'unblock').appendTo(row);
        rows.append(row);
      });
      $('#blacklist_page').text(blacklistPage + ' 페이지 · 전체 ' + data.total + '개');
      $('#blacklist_prev').prop('disabled', blacklistPage <= 1);
      $('#blacklist_next').prop('disabled', blacklistPage * 50 >= data.total);
    }
  });
}
$(document).on('click', '.blacklist_open_btn', function() {
  blacklistPage = 1; request_blacklist(); $('#download_blacklist_modal').modal('show');
});
$('#blacklist_prev').click(function() { if (blacklistPage > 1) { blacklistPage--; request_blacklist(); } });
$('#blacklist_next').click(function() { blacklistPage++; request_blacklist(); });
$(document).on('click', '.blacklist_action_btn', function() {
  var button = $(this);
  if (button.data('action') === 'unblock' && !confirm('이 콘텐츠의 차단을 해제하시겠습니까?')) return;
  var refreshList = $('#download_list_tbody').length ? capture_download_list_action_refresh() : null;
  $.ajax({
    url: '/' + package_name + '/ajax/' + sub + '/blacklist_action',
    type: 'POST', dataType: 'json', data: {key: button.data('key'), action: button.data('action')},
    success: function(data) {
      notify(data.msg || '처리 완료', data.ret === 'success' ? 'info' : 'warning');
      request_blacklist();
      if (refreshList && data.ret === 'success') refreshList();
    }
  });
});
$('#download_blacklist_modal').on('shown.bs.modal', function() {
  window.feederBlacklistTimer = setInterval(request_blacklist, 4000);
}).on('hidden.bs.modal', function() { clearInterval(window.feederBlacklistTimer); });
