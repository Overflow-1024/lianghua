"""Collection inputs, task state and scheduling; no provider or file I/O."""
from __future__ import annotations
import os
import random
import socket
import threading
import time
import uuid
import json
import re
from copy import deepcopy
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from protocol import DataError, Filter, SQLQuery, TableDef, TableQuery, _calendar_facts, _calendar_covers
from .methods import source_block

# A job has three states and one outcome. "How it ended" is not a state: nothing
# leaves ``finished``, so folding six outcomes into the state set would only add
# transitions that can never be legal. This is the same split GitHub Actions
# uses (status / conclusion) and it keeps the table small enough to read.
RUNNING, WAITING, FINISHED = 'running', 'awaiting_publish', 'finished'
OUTCOMES = ('succeeded', 'partial', 'failed', 'cancelled', 'interrupted')

# A retry only pays off when the wire failed. "The market had nothing to give"
# is an answer, not an outage, and retrying it forever is what kept a suspended
# stock in the queue. AWS Well-Architected REL05-BP03 lists the
# undifferentiated retry as an anti-pattern for this exact reason.
RETRYABLE = ('SSLError', 'SSL:', 'UNEXPECTED_EOF', 'Max retries', 'Timeout',
             'timed out', 'URLError', 'ConnectionError', 'ConnectionReset',
             'ConnectionRefused', 'RemoteDisconnected', '网络接收错误', 'Tunnel connection')
FACTUAL = ('no observations', 'not in the registered catalogue')
RETRY_BASE, RETRY_CAP, RETRY_LIMIT = 300, 1800, 4
# How often a fact table is reconciled when it has nothing outstanding. The
# registry already says what these are — ``data_type: market_facts`` — and the
# scheduler already reads that field to decide whether a target has a session
# watermark. It just never drew the second conclusion: a table with no time
# series has no session cadence to follow.
FACT_RECONCILE_DAYS = 7


def retry_verdict(error):
    """Split a failed run into 'retry' (wire), 'fact' (market) or 'blocked'."""
    text = str(error or '')
    if any(marker in text for marker in RETRYABLE):
        return 'retry'
    if any(marker in text for marker in FACTUAL):
        return 'fact'
    return 'blocked'


def retry_delay(attempt):
    """Capped exponential backoff with jitter, or None once exhausted.

    The first wait stays exactly ``RETRY_BASE``: callers schedule against a
    precise instant, and jitter there would push a due target off its own
    boundary. Later waits spread out, which is where collision actually hurts.
    """
    if attempt > RETRY_LIMIT:
        return None
    wait = min(RETRY_CAP, RETRY_BASE * 2 ** (attempt - 1))
    return wait + (random.uniform(0, wait * 0.1) if attempt > 1 else 0)

LEGAL = {
    (None, 'submit'): RUNNING,
    (None, 'fail'): FINISHED,
    (RUNNING, 'phase'): RUNNING,
    (RUNNING, 'fetched'): WAITING,
    (WAITING, 'merge'): RUNNING,
    (RUNNING, 'publish'): FINISHED,
    (WAITING, 'publish'): FINISHED,
    (RUNNING, 'fail'): FINISHED,
    (WAITING, 'fail'): FINISHED,
    (RUNNING, 'cancel'): FINISHED,
    (WAITING, 'cancel'): FINISHED,
    (RUNNING, 'expire'): FINISHED,
    (WAITING, 'expire'): FINISHED,
}
# A running job holds a lease it must renew; an expired lease is the only proof
# that the process holding it is gone. Airflow calls the same thing a zombie.
LEASE_SECONDS = 300
# A live job whose progress checkpoint has not moved for this long is stalled:
# the process may still be alive, but the business work is not advancing.
# Detection only reports the fact; it never cancels the job or frees its slot.
STALL_SECONDS = 120
JOB_SUMMARY = {'running': '进行中', 'awaiting_publish': '等待入库', 'succeeded': '成功',
               'partial': '部分完成', 'failed': '失败', 'cancelled': '已取消', 'interrupted': '已中断'}
BLOCK_SUMMARY = {'dns_unavailable': '数据源域名解析失败', 'permission_denied': '数据源访问权限不可用', 'proxy_unavailable': '数据源代理不可用',
                 'source_busy': '同来源任务仍在运行', 'waiting_for_dependency': '等待前置任务'}


class CalendarCoverageError(ValueError):
    pass


class Collect:
    """One execution engine for manual and scheduled source collection."""

    def __init__(self, sources, methods, slots=None):
        self.sources = sources
        self.methods = methods
        self.data = methods.data
        # A tick can find several due targets at once. Starting one thread per
        # target hits the store with all of them at the same time, which is how
        # seven jobs end up fighting over DuckDB. Slots bound the number that
        # actually collect; the rest wait, and the scheduler keeps ticking.
        try:
            limit = int(slots if slots is not None else os.environ.get('LIANGHUA_COLLECT_SLOTS', '2'))
        except (TypeError, ValueError):
            limit = 2
        self.slot_limit = max(1, limit)
        self._slots = threading.Semaphore(self.slot_limit)
        self._queued = set()
        self.data.define(TableDef(
            'collection_jobs', {'job_id': 'VARCHAR', 'settings': 'JSON'}, ('job_id',), ('settings',)))
        self.data.define(TableDef(
            'collection_schedules', {'source_id': 'VARCHAR', 'settings': 'JSON'},
            ('source_id',), ('settings',)))
        self._lock = threading.RLock()
        self._jobs = {}
        self._console_lock = threading.Lock()
        self._console_active = {}
        self._console_finished = {}
        self._active = set()
        self._cancelled = set()
        self._packets = {}
        self._job_sources = {}
        self._current_job_id = None
        self._fetch_thread = None
        self._merge_thread = None
        self._scheduler_error = None
        self._schedule_lock = threading.Lock()
        self._market_running = {}
        # A source's record total is a full-range count. It only changes when a
        # collection writes, so it is counted once and dropped on the next run
        # instead of rescanning every source on every page load.
        self._records_cache = {}
        self._recover_tasks()
        self._closed = False
        self._stop = threading.Event()
        self._shutdown_stuck = []
        self._thread = None
        self._workers = {}
        self._calendar_locks = {}
        # A console stream asks for the same market once a second; resolving a
        # name through the registry every time would scan it once a second too.
        self._console_scopes = {}

    def _console_view(self, name):
        """The few facts a control console needs, and nothing else.

        `collection.automatic` is a diagnostic view: it carries every job in the
        last run, including the full text of each provider failure, which came
        to over a megabyte. Pushing that to a browser that displays six numbers
        is not monitoring, it is a denial of service with extra steps. This view
        reads only the plan and the current job, both already in memory, and
        returns a bounded document suitable for a one-second stream.
        """
        scope = self._console_scopes.get(name)
        if scope is None:
            scope = self._market_config(name)['scope']
            self._console_scopes[name] = scope
        with self._lock:
            plan = self._market_summary(self._state('collection_schedules', 'market:' + scope) or {})
            active = [item for (market, _), item in self._market_running.items() if market == scope]
            automatic = next((item['job_id'] for item in active if item['job_id']), None)
            job_id = automatic or (self._current_job_id if not active else None)
            running = bool(self._active or active)
            scheduler = self._thread is not None and self._thread.is_alive()
        job = None
        if job_id is not None:
            try:
                saved = self.status(job_id)
                job = {'job_id': job_id, 'status': saved.get('status'),
                       'phase': saved.get('phase'), 'source_id': saved.get('source_id'),
                       'records': saved.get('records', 0), 'progress': saved.get('progress'),
                       'blocked_reason': saved.get('blocked_reason'), 'error': saved.get('error')}
            except KeyError:
                pass
        detail = (plan.get('error') or (job or {}).get('error'))
        return {
            'market': scope, 'at': time.time(),
            'enabled': bool(plan.get('enabled')), 'running': running,
            'scheduler': scheduler, 'phase': job['phase'] if job else 'planning' if active else None,
            'source_id': (job or {}).get('source_id'),
            'records': (job or {}).get('records', 0),
            'progress': (job or {}).get('progress'),
            'blocked_reason': (job or {}).get('blocked_reason'),
            'next_run_at': plan.get('next_at'), 'last_run_at': plan.get('last_run_at'),
            'last_outcome': plan.get('last_outcome'),
            'error': detail[:200] if isinstance(detail, str) else None,
        }

    def console(self):
        """Summarize market plans and recent collection jobs for the live feed."""
        registry = self.sources.describe()
        markets = {item['scope']: item.get('name') for item in registry.get('markets', ())}
        sources = {item['id']: item for item in registry.get('sources', ())}
        running, busy = self._work()
        scheduler = self._thread is not None and self._thread.is_alive()
        scheduler_error = self._scheduler_error
        planning = any(job['job_id'] is None for job in running.values())
        schedules = self._states('collection_schedules')
        plans = [self._market_summary(plan) for plan in schedules
                 if plan.get('kind') == 'market' and plan.get('market') in markets]
        with self._console_lock:
            active = len(self._console_active)
            jobs = [dict(item) for item in (
                *self._console_finished.values(), *self._console_active.values())]
        # Progress is a reading of work in flight, not a property of a log
        # line. Keep it in its own field so the event feed stays a record of
        # things that already happened. Reading the live counter must not take
        # _lock: callers hold it while a batch is in flight.
        tasks = []
        stalled = []
        now_dt = datetime.now()
        for job in jobs:
            if job['status'] != RUNNING:
                continue
            live = self._jobs.get(job['job_id'])
            progress = (live.get('progress') if live is not None else None) or job.get('progress') or {}
            # A task with no measurable units is still a current task: total=0
            # is the indeterminate state, not a reason to hide the work.
            # Identifiers are for machines; display names are for people. The
            # registry already carries the Chinese name, so show it and keep
            # the raw id nearby for diagnosis. Fall back when unregistered.
            source = sources.get(job['source_id'], {})
            name = source.get('name') or job['source_id']
            tasks.append({'label': name, 'id': job['source_id'],
                          'phase': (live or job).get('phase'),
                          'done': progress.get('done', 0),
                          'total': progress.get('total', 0), 'at': progress.get('at'),
                          'records': live.get('records', 0) if live is not None else 0})
            # Stall is read from the last progress checkpoint. An indeterminate
            # task (total=0) has no counter to go stale, so it is never stalled.
            at = progress.get('at')
            if progress.get('total', 0) and isinstance(at, str):
                try:
                    age = (now_dt - datetime.fromisoformat(at)).total_seconds()
                except ValueError:
                    continue
                if age >= STALL_SECONDS:
                    stalled.append((job['source_id'], int(age)))
        tasks.sort(key=lambda task: task['label'])
        queued = len(self._queued)
        latest_jobs = {}
        for job in jobs:
            key = (job['source_id'], job['market'], job['status'] == FINISHED)
            if key not in latest_jobs or job['order'] > latest_jobs[key]['order']:
                latest_jobs[key] = job
        # One axis only: when it happened. Level is a filter, not a sort key,
        # and a running job is a task above, never a log line promoted to the top.
        jobs = sorted(latest_jobs.values(), key=lambda job: job['order'], reverse=True)[:5]
        enabled = [plan for plan in plans if plan.get('enabled')]
        pending = [task['coverage_pending'] for plan in enabled for task in plan.get('targets', {}).values()
                   if task.get('coverage_pending') is not None]
        now = time.time()
        blocked = [(plan['market'], task['source_id'], reason)
                   for plan in enabled for target, task in plan['targets'].items()
                   if (reason := self._target_block(plan, target, now, running, busy))]
        next_at = min((plan['next_at'] for plan in enabled if plan.get('next_at') is not None),
                      default=None)
        latest = max((plan for plan in plans if plan.get('last_run_at')),
                     key=lambda plan: datetime.fromisoformat(plan['last_run_at']).timestamp(), default={})
        # A log records what has already happened. A running job is a current
        # reading in `tasks`; publishing it here would date an unfinished fact.
        events = [self._job_event(job, sources.get(job['source_id'], {}), markets.get(job['market']))
                  for job in jobs if job['status'] == FINISHED]
        errors = [str(error) for error in (
            scheduler_error, *(plan.get('error') for plan in plans),
            *(item.get('error') for item in schedules
              if item.get('enabled') and item.get('kind') != 'market')) if error]
        if enabled and not scheduler:
            errors.append('调度器已停止')
        # Facts keep one type discipline: numbers are counts, instants are text.
        # The plan stores next_at as epoch seconds; sending it raw makes the UI
        # render a million-digit count instead of a time.
        if isinstance(next_at, (int, float)) and not isinstance(next_at, bool):
            next_at = datetime.fromtimestamp(next_at, ZoneInfo('Asia/Shanghai')).strftime('%Y-%m-%d %H:%M:%S')
        facts = [
            {'label': '自动续采', 'value': '已开启' if enabled else '未开启'},
            {'label': '状态', 'value': '运行中' if running or busy else '空闲'},
            {'label': '下次续采', 'value': next_at},
            {'label': '最近结果', 'value': JOB_SUMMARY.get(latest.get('last_outcome'), '暂无')},
            {'label': '正在采集', 'value': f'{active} 个任务'},
        ]
        if errors:
            facts.append({'label': '异常原因', 'value': '；'.join(dict.fromkeys(errors))})
        if queued:
            facts.append({'label': '排队等待', 'value': f'{queued} 个任务'})
        if pending:
            facts.append({'label': '待补日线', 'value': sum(pending)})
        if planning and not active:
            facts.append({'label': '阶段', 'value': '准备采集'})
        if blocked:
            # One compact count on the card; every blocker stays reachable in
            # the hover detail instead of the first one claiming a whole row.
            detail = '；'.join(
                f'{markets[market] or market} · {sources.get(source, {}).get("name") or source}'
                f' · {BLOCK_SUMMARY.get(reason, reason)}'
                for market, source, reason in blocked)
            facts.append({'label': '阻塞', 'value': f'{len(blocked)} 项', 'detail': detail})
        if stalled:
            # One fact for all stalled tasks: the card is an overview, not a
            # per-task dump. Each named task still has its own live counter above.
            detail = '、'.join(f'{source} {age // 60} 分钟' for source, age in sorted(stalled))
            facts.append({'label': '进度停滞', 'value': detail})
        # One card owns both the schedule and the sources that feed it: they are
        # one subsystem, so splitting them into two cards only duplicated a lamp.
        return [{
            'key': 'collection', 'label': '行情采集 · 数据源',
            'level': ('error' if errors
                      else 'warn' if stalled else 'ok' if enabled else 'idle'),
            'summary': (('自动续采已开启' if enabled else '自动续采未开启')
                        + f' · {len(sources)} 个数据源' if markets else '未登记市场'),
            'facts': facts if markets else [],
            'tasks': tasks,
            'events': events,
            'detail': 'collection.automatic',
        }]

    @staticmethod
    def _job_event(job, source, market_name):
        name = source.get('name') or '未登记来源'
        provider = source.get('provider')
        subject = name.removeprefix(provider).strip() if provider else name
        action = f'从{provider}采集' if provider else '采集'
        result = JOB_SUMMARY.get(job['outcome'] or job['status'], '状态未知')
        if job['outcome'] == 'succeeded' and not job['records']:
            result = '完成，本次处理 0 条'
        detail = f'{action} {subject}{result}'
        blocked = job['blocked_reason']
        if blocked:
            detail += f'，{BLOCK_SUMMARY[blocked]}'
        if job['records']:
            detail += f'，处理 {job["records"]} 条'
        if job['failure_count']:
            detail += f'，{job["failure_count"]} 项失败'
        if job['requested_end']:
            detail += f'，目标截至 {job["requested_end"]}'
        if job['data_as_of']:
            detail += f'，本次记录截至 {job["data_as_of"]}'
        return {**{key: value for key, value in job.items() if key != 'order'},
                'provider': provider, 'data_type': source.get('data_type'),
                'label': f'{market_name} · {name}' if market_name else name, 'detail': detail}

    def _save(self, job):
        self.data.put_rows('collection_jobs', [{'job_id': job['job_id'],
            'settings': json.dumps(job, ensure_ascii=False, sort_keys=True,
                                   separators=(',', ':'), allow_nan=False)}],
            keys=('job_id',), refresh=True)
        self._jobs[job['job_id']] = job

        self._remember_job(job)

    def _remember_job(self, job):
        status = job.get('status')
        if status not in (RUNNING, WAITING, FINISHED):
            return
        at = job.get('finished_at') or job.get('started_at')
        failures = len(job.get('failures', ()))
        outcome = job.get('outcome')
        level = ('error' if outcome in ('failed', 'interrupted') else
                 'warn' if outcome in ('partial', 'cancelled') or failures else 'ok')
        event = {key: job.get(key) for key in (
            'job_id', 'source_id', 'market', 'status', 'outcome', 'phase', 'blocked_reason', 'data_as_of')}
        event.update(at=at, requested_end=job.get('request', {}).get('end'),
                     records=job.get('records', 0), failure_count=failures,
                     progress=deepcopy(job.get('progress')), level=level,
                     order=(datetime.fromisoformat(at).timestamp() if at else float('-inf'), job['job_id']))
        with self._console_lock:
            if status == FINISHED:
                self._console_active.pop(job['job_id'], None)
                key = (event['source_id'], event['market'])
                previous = self._console_finished.get(key)
                if previous is None or event['order'] >= previous['order']:
                    self._console_finished[key] = event
            else:
                self._console_active[job['job_id']] = event

    def _transition(self, job, event, *, outcome=None, **changes):
        """Move a job along the table above and persist it; refuse anything else.

        This is the only place that writes ``status``. Keeping the table and the
        write together is what makes the states real: a caller cannot invent a
        move, and an illegal one fails here instead of surfacing later as a job
        stuck in a shape nothing handles.
        """
        current = job.get('status')
        try:
            following = LEGAL[(current, event)]
        except KeyError:
            raise ValueError(f'no transition from {current!r} on {event!r}') from None
        if following == FINISHED and outcome not in OUTCOMES:
            raise ValueError(f'finishing requires a known outcome, not {outcome!r}')
        now = datetime.now().isoformat()
        job.update(changes)
        job.update(status=following, updated_at=now)
        if following == FINISHED:
            job.update(outcome=outcome, finished_at=now)
            for name in ('lease_owner', 'lease_expires_at'):
                job.pop(name, None)
        self._save(job)
        return job

    @staticmethod
    def _renew(job):
        """Extend the lease; called between batches so a live job stays live."""
        job['lease_owner'] = f'{socket.gethostname()}:{os.getpid()}'
        job['lease_expires_at'] = (datetime.now() + timedelta(seconds=LEASE_SECONDS)).isoformat()

    @staticmethod
    def _lease_dead(job):
        """True when nothing is holding this job any more.

        An expired timestamp is enough across machines; on this machine a dead
        pid is proof right away, so a restart does not wait out the full lease.
        """
        host, _, rest = str(job.get('lease_owner') or '').partition(':')
        pid, _, _ = rest.partition(':')
        if host == socket.gethostname() and pid.isdigit():
            try:
                os.kill(int(pid), 0)
            except OSError:
                return True
            if int(pid) != os.getpid():
                return False
        expires = job.get('lease_expires_at')
        return not expires or expires < datetime.now().isoformat()

    @staticmethod
    def _settings(row):
        value = row['settings']
        return json.loads(value) if isinstance(value, str) else value

    def _state(self, table, key, value=None):
        column = 'job_id' if table == 'collection_jobs' else 'source_id'
        query = TableQuery(table, (Filter(column, 'eq', key),))
        if value is not None:
            return self.data.put_rows(table, [{column: key, 'settings': json.dumps(
                value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)}],
                keys=(column,), refresh=True)
        rows = self.data.scan(query).table.to_pylist()
        return self._settings(rows[0]) if rows else None

    def _states(self, table):
        return [self._settings(row) for row in self.data.scan(TableQuery(table)).table.to_pylist()]

    def run(self, request, *, renew_catalogue=True):
        if self._closed:
            raise RuntimeError("collection is closed")
        # Counts taken before this write are stale by construction.
        self._records_cache.clear()
        if 'market' in request:
            return self._market(request, renew_catalogue=renew_catalogue)
        source = self._source(request)
        catalogue = source.get('params', {}).get('catalogue')
        if catalogue and not request.get('codes'):
            request = {**request, 'codes': [row['code'] for row in
                       self.methods.record_rows(self.sources.get(catalogue))]}
        result = self._run(source, self.methods.prepare_request(source, request),
                           split=source.get('data_type') != 'quotes')
        if result.get('outcome') == 'succeeded':
            return result
        reason = (' | '.join(str(item.get('error') or '') for item in result.get('failures') or ())
                  or str(result.get('error') or ''))
        # A dead provider deserves a second opinion; a market that had nothing
        # to give does not, and a data-contract error would fail twice the same
        # way. Only the wire earns the switch.
        if retry_verdict(reason) != 'retry':
            return result
        for backup in self.sources.fallbacks(source['id']):
            alt = self._run(backup, self.methods.prepare_request(backup, request),
                            split=backup.get('data_type') != 'quotes')
            if alt.get('outcome') == 'succeeded':
                return {**alt, 'fallback_from': source['id']}
        return result

    @staticmethod
    def _join(packets):
        """Combine observed results; retain each record's original evidence page."""
        result = {key: value for key, value in packets[0].items() if key != 'no_trade'}
        result.update(records=[], raw=[])
        requests = [packet['request'] for packet in packets]
        request = dict(requests[0])
        codes = [code for item in requests for code in item.get('codes', ())]
        if codes:
            request['codes'] = codes
        for field, choose in (('start', min), ('end', max)):
            values = [item[field] for item in requests if field in item]
            if values:
                request[field] = choose(values)
        result['request'] = request
        result['scope'] = dict(result['scope'])
        for field in ('codes', 'start', 'end'):
            if field in request:
                result['scope'][field] = request[field]
        for packet in packets:
            offset = len(result['raw'])
            result['raw'].extend(packet['raw'])
            result['records'].extend({**row, **({'raw_page': row['raw_page'] + offset}
                if row.get('raw_page') is not None else {})} for row in packet['records'])
        calendars = [packet['calendar'] for packet in packets if 'calendar' in packet]
        if calendars:
            result['calendar'] = {
                'sessions': sorted({day for value in calendars for day in value['sessions']}),
                'coverage': [span for value in calendars for span in value['coverage']]}
        no_trade = [row for packet in packets for row in packet.get('no_trade', ())]
        if no_trade:
            result['no_trade'] = no_trade
        observed = [packet['data_as_of'] for packet in packets if packet.get('data_as_of')]
        if observed:
            result['data_as_of'] = max(observed)
        return result

    # One commit writes one Parquet file, so the commit boundary decides how
    # many files a table ends up with. Counting securities made that a property
    # of how many securities exist rather than how much data arrived: 5,169
    # codes at 25 per commit became 207 commits and 1,776 files of ~9,500 rows
    # each, and every later scan had to open all of them. Count rows instead.
    BATCH_ROWS = 200_000

    @staticmethod
    def _cost(code, request, missing, starts):
        """Rows this security is expected to return. Grouping only, never a limit."""
        if missing is not None:
            return max(1, len(missing.get(code) or ()))
        if starts and starts.get(code):
            try:
                span = (date.fromisoformat(str(request['end']))
                        - date.fromisoformat(str(starts[code]))).days
            except ValueError:
                return 1
            # Sessions per calendar day, so a listing span becomes a row count.
            return max(1, int(span * 0.68))
        return 1

    def _batches(self, codes, size, request, missing, starts):
        """Group codes so one commit lands about ``BATCH_ROWS`` rows.

        A security is never split -- its gap window is one request either way --
        and the row cap is soft: one code with a decade of holes still gets its
        own commit instead of starving every other code behind it.
        """
        batch, cost = [], 0
        for code in codes:
            weight = self._cost(code, request, missing, starts)
            if batch and (len(batch) >= size or cost + weight > self.BATCH_ROWS):
                yield batch
                batch, cost = [], 0
            batch.append(code)
            cost += weight
        if batch:
            yield batch

    def _run(self, source, request, *, starts=None, missing=None, size=25, split=True, market=None):
        source_id = source['id']
        request = {**request, 'source_id': source_id}
        if type(size) is not int or size < 1:
            raise ValueError('collection batch size must be positive')
        codes = (request.get('codes') or [None]) if split else [None]
        if missing is not None:
            codes = [code for code in codes if missing.get(code)]
            request['codes'] = codes
        elif starts is not None:
            codes = [code for code in codes if not starts.get(code) or starts[code] <= request['end']]
            request['codes'] = codes
        progress = ({'done': 0, 'total': len(codes), 'unit': 'security', 'at': None}
                    if split and 'codes' in request else None)
        with self._lock:
            if self._closed:
                raise RuntimeError("collection is closed")
            if source_id in self._active:
                raise RuntimeError("source collection already running")
            self._active.add(source_id)
            job = {'job_id': uuid.uuid4().hex, 'source_id': source_id,
                   'market': market,
                   'request': dict(request), 'status': None, 'outcome': None, 'error': None,
                   'started_at': datetime.now().isoformat(), 'finished_at': None,
                   'progress': progress,
                   'snapshot_id': None, 'records': 0, 'failures': [], 'empty_codes': []}
            self._jobs[job['job_id']] = job
            self._job_sources[job['job_id']] = deepcopy(source)
        try:
            with self._lock:
                with self.data.transaction():
                    self._renew(job)
                    for (scope, target), running in self._market_running.items():
                        if running['thread'] == threading.get_ident():
                            job['market'] = scope
                            key = 'market:' + scope
                            plan = self._state('collection_schedules', key)
                            if plan is not None and running['market_job']:
                                task = plan['targets'][target]
                                task['last_job_id'] = job['job_id']
                                task.setdefault('last_job_ids', []).append(job['job_id'])
                                self._state('collection_schedules', key, plan)
                            running['job_id'] = job['job_id']
                    self._transition(job, 'submit', phase='fetch')
            done = 0
            for batch in self._batches(codes, size, request, missing, starts):
                job['phase'] = 'fetch'
                packets = []
                fetch_started = time.monotonic()
                for code in batch:
                    if job['job_id'] in self._cancelled:
                        raise RuntimeError('collection cancelled before publish')
                    unit = {**request, **({'codes': [code]} if code is not None else {})}
                    packet = None
                    try:
                        done += 1
                        if missing is not None:
                            days = missing[code]
                            unit['start'], unit['end'] = days[0], days[-1]
                        elif starts is not None:
                            if not starts.get(code):
                                raise ValueError('collection start is unknown; provide a range or a registered listing date')
                            unit['start'] = starts[code]
                        packet = self.methods.fetch(source, unit)
                        self.methods.validate(packet)
                        failures = packet.get('failures', [])
                        if not isinstance(failures, list) or any(not isinstance(item, dict)
                                or not item.get('error') for item in failures):
                            raise ValueError('packet failures must be a list of errors')
                        if missing is not None:
                            wanted = set(days)
                            packet = {**packet, 'records': [row for row in packet['records']
                                      if row['date'] in wanted]}
                        packets.append(packet)
                        job['failures'].extend(failures)
                        if not packet['records'] and not failures and code is not None:
                            job['empty_codes'].append(code)
                    except Exception as error:
                        job['failures'].append({'code': code, 'error': f'{type(error).__name__}: {error}'})
                        evidence = packet['raw'] if packet is not None else getattr(error, 'evidence', ())
                        if evidence:
                            try:
                                self.methods.log({'source_id': source_id, 'request': unit,
                                                  'error': str(error), 'raw': evidence})
                            except Exception as log_error:
                                job['log_error'] = f'{type(log_error).__name__}: {log_error}'
                        if blocked := source_block(error):
                            job['blocked_reason'] = blocked
                            break
                    finally:
                        # Count each security as soon as it is attempted, not
                        # once per batch. The store still sees one save per
                        # batch; only the in-memory counter moves every time.
                        if progress is not None:
                            progress.update(done=done, at=datetime.now().isoformat())
                publish_started = time.monotonic()
                if packets:
                    job['phase'] = 'publish'
                    packet = self._join(packets)
                    if job['job_id'] in self._cancelled:
                        raise RuntimeError('collection cancelled before publish')
                    try:
                        result = self.methods.publish(source, packet)
                        job['records'] += result['records']
                        job['failures'].extend(result['failures'])
                        observed = result.get('data_as_of')
                        if observed is not None:
                            job['data_as_of'] = max(observed, job.get('data_as_of', observed))
                        if result['ref'] is not None:
                            job['snapshot_id'] = result['ref'].sha256
                        if result.get('snapshot_id') is not None:
                            job['snapshot_id'] = result['snapshot_id']
                        # Rows are in, their provenance is not. Counted as a
                        # failure so the job lands on "partial" instead of
                        # "succeeded": silence here is how 9 batches of audit
                        # loss went unnoticed in service.log.
                        if result.get('evidence_error'):
                            job['evidence_error'] = result['evidence_error']
                            job['failures'].append({'code': 'audit',
                                                    'error': result['evidence_error']})
                    except Exception as error:
                        job['failures'].extend({'code': code, 'error': f'{type(error).__name__}: {error}'}
                            for item in packets for code in item['request'].get('codes', [None]))
                # Where the time went, kept with the job. "It took five hours"
                # is not a diagnosis; fetch vs publish vs the rest is, and it
                # costs two monotonic readings per commit.
                spent = job.setdefault('spend', {'fetch': 0.0, 'publish': 0.0, 'commits': 0})
                spent['publish'] += round(time.monotonic() - publish_started, 3)
                spent['fetch'] += round(publish_started - fetch_started, 3)
                spent['commits'] += 1
                self._renew(job)
                self._save(job)
                if job.get('blocked_reason'):
                    break
            # Maintenance belongs at a job boundary, not inside a batch: a
            # commit writes one Parquet file and nothing else ever merged them,
            # so a table appended to for weeks becomes a table every later scan
            # must open part by part. ``compact_bulk`` leaves a table alone
            # below its threshold, so the rewrite is paid once per threshold
            # commits. A failure here must not turn a finished collection into
            # a failed one, so it is recorded and the job moves on.
            if job['records'] and job['job_id'] not in self._cancelled:
                try:
                    merged = self.data.compact_bulk()
                    if merged:
                        job['compacted'] = merged
                except Exception as error:
                    job['compaction_error'] = f'{type(error).__name__}: {error}'
            if job['records'] and job['snapshot_id'] is None:
                job['snapshot_id'] = self.methods.records(source, limit=0, include_audit=False)['snapshot_id']
            if job['failures']:
                job['error'] = '; '.join(f"{item['code']}: {item['error']}" for item in job['failures'])
                self._transition(job, 'publish', phase='publish',
                                 outcome='partial' if job['records'] else 'failed')
            else:
                self._transition(job, 'publish', phase='publish', outcome='succeeded')
        except Exception as error:
            message = f'{type(error).__name__}: {error}'
            job['error'] = message
            if job.get('status') != FINISHED:
                cancelled = job['job_id'] in self._cancelled
                try:
                    self._transition(job, 'cancel' if cancelled else 'fail',
                                     outcome='cancelled' if cancelled else 'failed', error=message)
                except Exception as store_error:
                    # The store itself is unavailable; keep the result honest in
                    # memory so the caller still learns what happened.
                    job.update(status=FINISHED, outcome='cancelled' if cancelled else 'failed',
                               finished_at=datetime.now().isoformat(),
                               save_error=f'{type(store_error).__name__}: {store_error}')
        finally:
            try:
                if job.get('status') == FINISHED:
                    try:
                        self._save(job)
                    except Exception as error:
                        job['save_error'] = f'{type(error).__name__}: {error}'
            finally:
                with self._lock:
                    self._active.discard(source_id)
                    self._cancelled.discard(job['job_id'])
        return dict(job)

    def _market_config(self, name):
        registry = self.sources.describe()
        markets = [item for item in registry.get('markets', ())
                   if name in (item['scope'], item.get('name'), *item.get('aliases', ()))]
        if len(markets) != 1:
            raise ValueError('market must be registered uniquely: ' + str(name))
        return markets[0]

    def _market(self, value, *, renew_catalogue):
        """Resolve registered market intentions inside the collection module."""
        market = self._market_config(value['market'])
        command = value.get('command')
        if command not in {'range', 'latest', 'check', 'status'}:
            raise ValueError('invalid collection command')
        if command == 'status':
            return {'market': market['scope'], 'sources': self.handle('collection.sources', {})}
        today = datetime.now(ZoneInfo(market['timezone'])).date().isoformat()
        if command != 'latest' and ('start' in value) != ('end' in value):
            raise ValueError('start and end are required together')
        if command == 'range' and 'start' not in value:
            raise ValueError('range requires start and end')
        if command == 'latest' and 'start' in value:
            raise ValueError('latest determines dates from stored observations')
        if 'end' in value:
            if date.fromisoformat(value['end']) > date.fromisoformat(today):
                raise ValueError('dates must not be in the future')
        if 'start' in value:
            if (date.fromisoformat(value['start']) > date.fromisoformat(value['end'])
                    or value['end'] > today):
                raise ValueError('dates must be ordered and not in the future')
        spec = market['collect']
        kinds = value.get('data') or spec.get('default', [])
        if kinds == ['all']:
            kinds = list(spec['data'])
        if not kinds or any(kind not in spec['data'] for kind in kinds):
            raise ValueError('collection data type is not registered')
        selected = value.get('codes') or spec.get('codes')
        jobs, plans, requests, catalogue = [], [], [], None
        for kind in kinds:
            binding = spec['data'][kind]
            source = self.sources.get(binding['source'])
            market_scope = binding.get('scope') == 'market'
            codes = binding.get('codes', selected)
            # Listing dates come from the security relation inside the
            # difference query, so the catalogue is only needed to resolve an
            # unstated universe -- never to supply a starting date.
            starts = None
            if not market_scope and 'codes' not in binding and codes is None:
                if catalogue is None:
                    securities = spec['securities']
                    directory = self.sources.get(securities['source'])
                    refresh_catalogue = command != 'check' and renew_catalogue
                    if refresh_catalogue:
                        update = self.run({'source_id': directory['id'], 'refresh': True,
                            **({'exchanges': securities['exchanges']} if 'exchanges' in securities else {})})
                        jobs.append(update)
                    catalogue, exchanges = {}, set()
                    if not refresh_catalogue or update.get('outcome') == 'succeeded' or update.get('records'):
                        rejected = {item['code'] for item in update['failures']} if refresh_catalogue else set()
                        for row in self.methods.record_rows(directory):
                            code = row[securities['code']]
                            if (any(row.get(field) not in allowed for field, allowed in securities.get('filters', {}).items())
                                    or market.get('code_pattern') and not re.fullmatch(market['code_pattern'], code)):
                                continue
                            exchanges.add(code.split('.')[0])
                            opened, closed = row.get(securities.get('from')), row.get(securities.get('to'))
                            if (code in rejected or opened and opened > value.get('end', today)
                                    or closed and ('start' not in value or closed < value['start'])):
                                continue
                            catalogue[code] = opened
                        if set(securities.get('exchanges', ())) - exchanges:
                            raise ValueError('security catalogue is missing a registered exchange')
                if codes is None:
                    codes = sorted(catalogue)
            if not codes and not market_scope:
                if any(job.get('outcome') in ('failed', 'interrupted') for job in jobs):
                    continue
                raise ValueError('no securities in the requested interval')
            request = {key: value[key] for key in ('start', 'end', 'fields', 'refresh') if key in value}
            request['source_id'] = source['id']
            if codes:
                request['codes'] = sorted(set(codes))
            missing = None
            if 'start' not in request:
                end = request.get('end', today)
                request['end'] = end
                if market_scope:
                    first = min(span['start'] for span in self.data.calendar(source['dataset_id'])['coverage'])
                    cursor = date.fromisoformat(first)
                    for job in sorted((job for job in self._states('collection_jobs')
                                       if job.get('source_id') == source['id']
                                       and job.get('outcome') == 'succeeded'
                                       and job.get('request', {}).get('start')
                                       and job.get('request', {}).get('end')),
                                      key=lambda job: job['request']['start']):
                        left = date.fromisoformat(job['request']['start'])
                        right = date.fromisoformat(job['request']['end'])
                        if left > cursor:
                            break
                        if right >= cursor:
                            cursor = right + timedelta(days=1)
                    request['start'] = min(cursor, date.fromisoformat(end)).isoformat()
                elif command != 'check' and not spec.get('poll_seconds') and (
                    source.get('data_type') == 'daily' or source.get('method') == 'daily'
                ):
                    # Ask the store what is absent instead of inferring it from
                    # the last stored day. The difference knows about sessions
                    # the watermark cannot see, and it is one query.
                    probe = self.methods.prepare_request(source, {**request, 'start': end})
                    missing = self.methods.pending_days(source, request['codes'], end=end,
                                                        fields=probe.get('fields'))
                    if missing is None:
                        raise CalendarCoverageError('daily collection requires a registered trading calendar')
                if missing is None and not market_scope:
                    # Observed calendars end at the last published value.
                    # Resume from that value to discover new dates.
                    starts = self.methods.last_dates(source, codes) if starts is None else starts
                    if catalogue is not None:
                        starts.update({code: catalogue[code] for code in codes
                                       if code not in starts and catalogue.get(code)})
                    if command != 'check':
                        due_starts = [day for day in starts.values() if day <= end]
                        request['start'] = min(due_starts) if due_starts else end
                elif missing is not None:
                    absent = [day for days in missing.values() for day in days]
                    request['start'] = min(absent) if absent else end
            if command == 'check':
                for code in codes or [None]:
                    unit = {**request, **({'codes': [code]} if code is not None else {})}
                    if starts is not None:
                        if not starts.get(code):
                            raise ValueError('collection start is unknown: ' + code)
                        unit['start'] = starts[code]
                    if code is None:
                        plans.append({'data': kind, 'request': unit,
                                      'coverage': {'complete': False, 'status': 'unknown'}})
                        continue
                    plans.append({'data': kind, 'request': unit,
                                  'coverage': self.methods.inspect(source, unit)['coverage']})
                continue
            requests.append((source, self.methods.prepare_request(source, request), starts, missing, not market_scope))
        uncovered, uncovered_codes, uncovered_spans = None, set(), []
        for source, request, starts, missing, split in requests:
            job = self._run(source, request, starts=starts, missing=missing,
                            size=spec.get('batch_size', 25), split=split, market=market['scope'])
            jobs.append(job)
            if missing is not None and uncovered is None:
                uncovered = 0
            if missing:
                remaining = self.methods.pending_days(source, list(missing), start=request['start'],
                                                      end=request['end'], fields=request.get('fields'))
                # Count per code, not as one total: a bare sum reads as a
                # property of the market, while what it actually is, is a
                # property of this run's window. Keep both so the sentence
                # that reaches an operator names its own scope.
                left = {code: sorted(set(days) & set(remaining.get(code, ())))
                        for code, days in missing.items()}
                left = {code: days for code, days in left.items() if days}
                if left:
                    uncovered += sum(len(days) for days in left.values())
                    uncovered_codes.update(left)
                    span = f"{request['start']}..{request['end']}"
                    if span not in uncovered_spans:
                        uncovered_spans.append(span)
        if command == 'check':
            return {'market': market['scope'], 'status': 'complete' if all(
                plan['coverage']['complete'] for plan in plans) else 'incomplete', 'plans': plans}
        failures = [item for job in jobs for item in job.get('failures', ())]
        failures.extend({'code': None, 'error': job.get('error')} for job in jobs
                        if job.get('outcome') in ('failed', 'interrupted', 'cancelled') and not job.get('failures'))
        outcome = 'succeeded'
        if failures:
            outcome = 'partial' if any(job.get('records', 0) for job in jobs) else 'failed'
        elif uncovered:
            outcome = 'partial'
        errors = [f"{item['code']}: {item['error']}" for item in failures]
        if uncovered:
            # The count is only as meaningful as its scope: same number over a
            # week is a bug, over a decade is a suspension. Say which one.
            errors.append(f'{uncovered} expected daily bars are still missing for '
                          f'{len(uncovered_codes)} {"code" if len(uncovered_codes) == 1 else "codes"} '
                          f'in {" ".join(uncovered_spans)}')
        return {'market': market['scope'], 'outcome': outcome, 'coverage_pending': uncovered,
                'blocked_reason': next((job['blocked_reason'] for job in jobs if job.get('blocked_reason')), None),
                'jobs': jobs, 'failures': failures,
                'error': '; '.join(errors) or None}

    def _source(self, request):
        source_id = request.get("source_id")
        if source_id is not None:
            return self.sources.get(source_id)
        mode = request.get("mode", "auto")
        data_type = request.get("data_type")
        if data_type is None:
            matches = [source for source in self.sources.list()
                       if source.get("default") is True and
                       mode in source.get("modes", ())]
            if len(matches) != 1:
                raise ValueError(f"expected one default source for mode {mode}, found {len(matches)}")
            return matches[0]
        return self.sources.select(mode=mode, data_type=data_type)

    def _fetch_only(self, request):
        source = self._source(request)
        source_id = source["id"]
        request = self.methods.prepare_request(source, request)
        request["source_id"] = source_id
        with self._lock:
            if source_id in self._active:
                raise RuntimeError("source collection already running")
            self._active.add(source_id)
        job = {"job_id": uuid.uuid4().hex, "source_id": source_id,
               "request": dict(request), "status": None, "outcome": None,
               "error": None, "started_at": datetime.now().isoformat(),
               "finished_at": None, "snapshot_id": None, "records": 0}
        self._jobs[job["job_id"]] = job
        self._job_sources[job['job_id']] = deepcopy(source)
        self._current_job_id = job["job_id"]
        self._renew(job)
        self._transition(job, 'submit', phase="fetch")
        self._fetch_thread = threading.Thread(
            target=self._fetch_task, args=(source, request, job), daemon=True)
        self._fetch_thread.start()
        return {"ok": True}

    def _fetch_task(self, source, request, job):
        source_id = source["id"]
        try:
            self._renew(job)
            self._save(job)
            packet = self.methods.fetch(source, request)
            self.methods.validate(packet)
            if job["job_id"] in self._cancelled:
                self._transition(job, 'cancel', outcome='cancelled',
                                 phase="fetch", error="collection stopped")
            else:
                self._packets[job["job_id"]] = packet
                self._transition(job, 'fetched', phase="validate", records=len(packet["records"]))
        except Exception as error:
            if job.get('status') != FINISHED:
                self._transition(job, 'fail', outcome='failed', phase="fetch",
                                 error=f"{type(error).__name__}: {error}")
        finally:
            with self._lock:
                self._active.discard(source_id)

    def _recover_tasks(self):
        """Resolve jobs whose process is gone; leave the ones still held.

        The old test was "status is running or fetched", which cannot tell a
        live worker from a dead one and would fail a job another process was
        still writing. The lease answers that, and a dead pid on this machine
        answers it without waiting the lease out.
        """
        for job in self._states('collection_jobs'):
            if job.get('status') in (RUNNING, WAITING) and self._lease_dead(job):
                try:
                    self._transition(job, 'expire', outcome='interrupted',
                                     error="collection interrupted before publish")
                except ValueError:
                    pass
            self._jobs[job['job_id']] = job
            self._remember_job(job)

    @staticmethod
    def _fetch_view(job):
        ready = job.get("status") == WAITING
        return {"ok": ready, "status": job.get("status"), "outcome": job.get("outcome"),
                "job_id": job["job_id"], "done": 1 if ready else 0,
                "total": 1, "rows": job.get("records", 0), "empty": 0,
                "failed": [] if ready else [job["source_id"]],
                "current": job.get("source_id", ""), "finished_at": job.get("finished_at"),
                "error": job.get("error"), "log": []}

    def _merge_task(self, job_id, dry_run):
        try:
            packet = self._packets[job_id]
            job = self.status(job_id)
            source = self._job_sources[job_id]
            stats = self.methods.prepare(source, packet)
            if dry_run:
                # A dry run answers "what would this write" and consumes nothing,
                # so the job stays where it is and can still be published after.
                job.update(dry_run=stats)
                self._save(job)
                return
            result = self.methods.publish(source, packet)
            failures = result['failures']
            self._transition(job, 'publish', phase='publish', merge=stats,
                             records=result['records'], failures=failures, data_as_of=result.get('data_as_of'),
                             outcome=('partial' if failures and result['records'] else
                                      'failed' if failures else 'succeeded'),
                             error='; '.join(f"{item['code']}: {item['error']}"
                                             for item in failures) or None)
            if result['ref'] is not None:
                job['snapshot_id'] = self.methods.records(source, limit=0, include_audit=False)['snapshot_id']
                self._save(job)
            self._packets.pop(job_id, None)
        except Exception as error:
            job = self.status(job_id)
            if job.get('status') != FINISHED:
                self._transition(job, 'fail', phase="publish", outcome='failed',
                                 error=f"{type(error).__name__}: {error}")

    def _merge_current(self, dry_run):
        job_id = self._current_job_id
        if not job_id or job_id not in self._packets:
            raise RuntimeError("no fetched collection task")
        job = self.status(job_id)
        if job.get('status') != WAITING:
            raise RuntimeError("merge already running")
        if not dry_run:
            self._renew(job)
            self._transition(job, 'merge', phase='publish')
        self._merge_thread = threading.Thread(target=self._merge_task,
                                              args=(job_id, bool(dry_run)), daemon=True)
        self._merge_thread.start()
        return {"ok": True, "status": RUNNING, "job_id": job_id,
                "dryRun": bool(dry_run), "error": None}

    def schedule(self, source_id, settings):
        source = self.sources.get(source_id)
        value = dict(settings)
        request = value.pop("input", value.pop("request", {}))
        if not isinstance(request, dict):
            raise TypeError("schedule request must be an object")
        enabled = bool(value.get("enabled", False))
        interval = value.get("interval_seconds", 60)
        if type(interval) is not int or interval < 30:
            raise ValueError("interval must be at least 30 seconds")
        if "start" in request and "end" in request:
            try:
                window_days = max(0, (date.fromisoformat(request["end"]) -
                                      date.fromisoformat(request["start"])).days)
            except (TypeError, ValueError) as error:
                raise ValueError("schedule request must contain valid start and end") from error
        else:
            window_days = value.get("window_days", 0)
            if type(window_days) is not int or window_days < 0:
                raise ValueError("window_days must be non-negative")
        now = time.time()
        value = {
            "source_id": source["id"], "enabled": enabled,
            "interval_seconds": interval, "request": deepcopy(request),
            "window_days": window_days,
            "next_at": now + interval if enabled else None,
            "error": None,
        }
        with self._lock:
            self._state('collection_schedules', source_id, value)
        return value

    @staticmethod
    def _session_at(market, plan, day):
        zone = ZoneInfo(market['timezone'])
        close = datetime.strptime(market['session_close'], '%H:%M').time()
        return (datetime.combine(day, close, tzinfo=zone) + timedelta(seconds=plan['delay_seconds'])).timestamp()

    def _market_calendar(self, market):
        try:
            return _calendar_facts(self.data.object(market['calendar']))
        except (DataError, TypeError, ValueError) as error:
            raise CalendarCoverageError(f'calendar unavailable: {error}') from error

    def _market_next(self, market, plan, now):
        zone = ZoneInfo(market['timezone'])
        sessions, coverage = self._market_calendar(market)
        local = datetime.fromtimestamp(now, zone)
        today = local.date()
        last = date.fromisoformat(plan['last_session']) if plan.get('last_session') else None
        if plan.get('retry_at') is None:
            wait = self._reconcile_at(plan, now)
            if wait is not None:
                return wait
        previous = [left for left, _ in coverage if left <= today]
        start = min(last + timedelta(days=1), today) if last else min(previous, default=today)
        if not _calendar_covers(coverage, start, today):
            raise CalendarCoverageError('calendar does not cover the collection period')
        due = [day for day in sessions if day <= today and self._session_at(market, plan, day) <= now and
               (last is None or day > last)]
        if due:
            retry = plan.get('retry_at')
            start = self._session_at(market, plan, due[-1])
            return max(start, retry) if retry is not None else start
        future = [day for day in sessions if self._session_at(market, plan, day) > now]
        if not future or not _calendar_covers(coverage, today, future[0]):
            raise CalendarCoverageError('calendar does not cover the next session')
        return self._session_at(market, plan, future[0])

    @staticmethod
    def _reconcile_at(plan, now):
        """When a fact table may be reconciled again, or None to take the session.

        A fact table is a dimension, not a time series: it changes when a
        corporate action is announced, not when the market closes. Reconciling
        it every session walked 5224 securities to learn nothing, and it held
        one of the two collection slots while it did — the daily backfill queued
        behind it all weekend.

        ``last_session`` cannot throttle this, because the request is
        ``command: latest``: one sweep covers the whole universe however far
        behind the ledger says it is. Only the previous run's start can.
        """
        every, run_at = plan.get('every_days'), plan.get('last_run_at')
        if not every or not run_at:
            return None
        earliest = datetime.fromisoformat(run_at).timestamp() + every * 86400
        return earliest if earliest > now else None

    def _market_plan(self, name, enabled):
        if type(enabled) is not bool:
            raise ValueError('enabled must be boolean')
        market = self._market_config(name)
        owner = (market.get('collect') or {}).get('auto_with', market['scope'])
        now = time.time()
        with self._lock, self.data.transaction():
            for item in self.sources.describe().get('markets', ()):
                if (item.get('collect') or {}).get('auto_with', item['scope']) == owner:
                    self._save_market_plan(item, enabled, now)
        return self._market_status(market['scope'])

    def _save_market_plan(self, market, enabled, now, *, startup=False):
        key = 'market:' + market['scope']
        saved = self._state('collection_schedules', key) or {}
        spec = market['collect']
        interval = spec.get('poll_seconds')
        if interval is not None and (type(interval) is not int or interval < 30):
            raise ValueError('poll_seconds must be an integer of at least 30 seconds')
        plan = {'kind': 'market', 'market': market['scope'], 'enabled': enabled,
                'delay_seconds': saved.get('delay_seconds', 1800), 'poll_seconds': interval, 'targets': {}}
        registered = {item['id']: item for item in self.sources.describe().get('sources', ())}
        securities = spec.get('securities')
        catalogue = 'source:' + securities['source'] if securities else None
        for name in spec.get('default', ()):
            binding = spec['data'][name]
            dependency = (catalogue if binding.get('scope') != 'market' and not spec.get('codes')
                          and 'codes' not in binding else None)
            if dependency:
                plan['targets'][dependency] = {
                    'source_id': securities['source'], 'request': {'source_id': securities['source'],
                    'refresh': True, **({'exchanges': securities['exchanges']} if 'exchanges' in securities else {})},
                }
            request = {'market': market['scope'], 'command': 'latest', 'data': [name]}
            plan['targets'][name] = {'source_id': binding['source'], 'request': request,
                                     'depends_on': dependency}
        previous = saved.get('targets', {})
        for name, target in plan['targets'].items():
            state = previous.get(name, {})
            for field in ('last_session', 'last_run_at', 'last_outcome', 'last_job_id', 'last_job_ids',
                          'retry_at', 'retry_count', 'error', 'coverage_pending', 'blocked_reason'):
                # A retry clock belongs to the process that set it. The jobs it
                # was waiting on are declared interrupted on startup, so a new
                # process inherits the watermark and not the waiting: otherwise
                # an eight-hour-old retry from a dead session is served first.
                if field in state and not (startup and field in ('retry_at', 'retry_count')):
                    target[field] = state[field]
            source = registered.get(target['source_id'], {})
            daily = source.get('data_type') == 'daily' or source.get('method') == 'daily'
            if source.get('data_type') == 'market_facts':
                target['every_days'] = FACT_RECONCILE_DAYS
            if not state and not daily:
                target['last_session'] = saved.get('last_session')
            if not previous and interval and saved.get('poll_seconds') == interval and saved.get('retry_at'):
                target.update(retry_at=saved['retry_at'], error=saved.get('error'))
            if daily and not interval and startup:
                target['last_session'] = None
            target['next_at'] = None
            if enabled:
                try:
                    target['next_at'] = (target.get('retry_at') or now if interval else
                                         self._market_next(market, {**plan, **target}, now))
                    if not target.get('retry_at'):
                        target['error'] = None
                except CalendarCoverageError as error:
                    target['error'] = f'{type(error).__name__}: {error}'
                    target['next_at'] = now if market.get('calendar_source') else now + 300
        self._state('collection_schedules', key, plan)

    @staticmethod
    def _market_summary(plan):
        targets = list(plan.get('targets', {}).values())
        latest = max((item for item in targets if item.get('last_run_at')),
                     key=lambda item: datetime.fromisoformat(item['last_run_at']).timestamp(), default={})
        ids = [identity for item in targets for identity in item.get('last_job_ids', ())]
        return {**plan, 'next_at': min((item['next_at'] for item in targets
                                      if item.get('next_at') is not None), default=None),
                'last_run_at': latest.get('last_run_at'), 'last_outcome': latest.get('last_outcome'),
                'last_job_id': latest.get('last_job_id') or (ids[-1] if ids else None),
                'last_job_ids': ids, 'error': next((item['error'] for item in targets if item.get('error')), None)}

    def _market_status(self, name):
        market = self._market_config(name)
        key = 'market:' + market['scope']
        with self._lock:
            plan = self._market_summary(self._state('collection_schedules', key) or {})
            active = [item for (scope, _), item in self._market_running.items() if scope == market['scope']]
            running = bool(active)
            job_id = next((item['job_id'] for item in active if item['job_id']), plan.get('last_job_id'))
            saved = self.status(job_id) if job_id else None
            fields = ('job_id', 'source_id', 'status', 'outcome', 'phase', 'records',
                      'empty_codes', 'failures', 'started_at', 'finished_at', 'error',
                      'progress', 'blocked_reason')
            job = ({key: saved.get(key) for key in fields} if saved is not None else None)
            jobs = [{key: saved.get(key) for key in fields}
                    for identity in plan.get('last_job_ids', [])
                    if (saved := self.status(identity)) is not None]
            now = time.time()
            running_tasks, busy = self._work()
            targets = [{**{field: item.get(field) for field in (
                'source_id', 'next_at', 'retry_at', 'last_session', 'last_outcome', 'coverage_pending', 'last_job_id')},
                'target': name, 'running': (market['scope'], name) in self._market_running,
                'blocked_reason': self._target_block(plan, name, now, running_tasks, busy) if plan.get('enabled') else None,
                'error': (item.get('error') or '')[:200] or None}
                for name, item in plan.get('targets', {}).items()]
        return {'market': market['scope'], 'enabled': plan.get('enabled', False),
                'running': running, 'scheduler_running': self._thread is not None and self._thread.is_alive(),
                'next_run_at': plan.get('next_at'),
                'last_run_at': plan.get('last_run_at'), 'last_outcome': plan.get('last_outcome'),
                'schedule_error': plan.get('error'), 'scheduler_error': self._scheduler_error,
                'job': job, 'jobs': jobs, 'targets': targets}

    def _renew_calendar(self, market, plan, now):
        source_id = market.get('calendar_source')
        if not source_id:
            raise CalendarCoverageError('calendar source is not registered')
        source = self.sources.get(source_id)
        if (source.get('data_type') != 'calendar' or not source.get('dataset_id')
                or market.get('calendar') != 'calendar:' + source['dataset_id']):
            raise CalendarCoverageError('calendar source does not match the market calendar')
        today = datetime.fromtimestamp(now, ZoneInfo(market['timezone'])).date()
        try:
            _, coverage = self._market_calendar(market)
        except CalendarCoverageError:
            coverage = ()
        previous = [left for left, _ in coverage if left <= today]
        last = date.fromisoformat(plan['last_session']) if plan.get('last_session') else None
        start = min(last + timedelta(days=1), today) if last else min(previous, default=today - timedelta(days=31))
        for left, right in coverage:
            if left > start:
                break
            if right >= start:
                start = right + timedelta(days=1)
        end = max(start, today) + timedelta(days=31)
        following = [left for left, _ in coverage if left > start]
        if following:
            end = min(end, min(following) - timedelta(days=1))
        job = self.run({'source_id': source_id, 'start': start.isoformat(), 'end': end.isoformat()})
        if job.get('outcome') != 'succeeded':
            raise CalendarCoverageError('calendar collection failed: ' + str(job.get('error') or job.get('outcome')))

    def _tick_market(self, schedule, now):
        scope, target = schedule['market'], schedule['target']
        key = 'market:' + scope
        changes = {}
        attempt = 0
        started = time.monotonic()
        try:
            market = self._market_config(scope)
            with self._lock:
                current = self._state('collection_schedules', key)
                if self._closed or not current or not current.get('enabled'):
                    return
                plan = {**current, **current['targets'][target]}
                if plan['next_at'] is None or plan['next_at'] > now:
                    return
                self._market_running[scope, target] = {
                    'thread': threading.get_ident(), 'job_id': None, 'market_job': False}
            local = datetime.fromtimestamp(now, ZoneInfo(market['timezone']))
            interval = plan.get('poll_seconds')
            next_at = plan['next_at']
            if not interval:
                try:
                    next_at = self._market_next(market, plan, now)
                except CalendarCoverageError:
                    changes.update(last_run_at=local.isoformat(), last_outcome='failed')
                    with self._calendar_locks.setdefault(market['calendar'], threading.Lock()):
                        try:
                            next_at = self._market_next(market, plan, now)
                        except CalendarCoverageError:
                            self._renew_calendar(market, plan, now)
                            next_at = self._market_next(market, plan, now)
                    changes.clear()
            if next_at is None or next_at > now:
                changes.update(next_at=next_at, error=None)
                return
            if interval:
                end = local.date()
                if self._session_at(market, plan, end) > now:
                    end -= timedelta(days=1)
            else:
                sessions, _ = self._market_calendar(market)
                due = [day for day in sessions if self._session_at(market, plan, day) <= now]
                if not due:
                    raise ValueError('calendar has no completed session')
                end = due[-1]
            with self._lock:
                current = self._state('collection_schedules', key)
                if self._closed or not current or not current.get('enabled'):
                    return
                dependency = plan.get('depends_on')
                if dependency and (current['targets'][dependency].get('last_session') or '') < end.isoformat():
                    return
                attempt = int(current['targets'][target].get('retry_count') or 0)
                current['targets'][target]['last_job_ids'] = []
                self._state('collection_schedules', key, current)
                self._market_running[scope, target]['market_job'] = True
            changes.update(last_run_at=local.isoformat(), last_outcome='failed')
            request = dict(plan['request'])
            if 'market' in request:
                request['end'] = end.isoformat()
                result = self.run(request, renew_catalogue=False) if dependency else self.run(request)
            else:
                job = self.run(request)
                result = {**job, 'jobs': [job]}
            outcome = result.get('outcome')
            if outcome not in OUTCOMES:
                raise ValueError('market collection returned an invalid outcome')
            jobs = result.get('jobs', [])
            ids = [job['job_id'] for job in jobs if job.get('job_id')]
            changes.update(last_outcome=outcome, error=result.get('error'), last_job_ids=ids,
                           coverage_pending=result.get('coverage_pending'), blocked_reason=result.get('blocked_reason'))
            if ids:
                changes['last_job_id'] = ids[-1]
            if outcome != 'succeeded':
                reason = ' | '.join(str(item.get('error') or '')
                                    for item in result.get('failures') or ()) or str(result.get('error') or '')
                verdict = retry_verdict(reason)
                # Every complaint except the market's own silence earns the
                # same backoff. What it must not earn is an unbounded one: the
                # probe used to restart its own counter, so a shortfall that
                # could never close — one security suspended in 2011 — kept the
                # daily target pinned to that session and re-walked the whole
                # universe every five minutes, weekends included.
                delay = None if verdict == 'fact' else retry_delay(attempt + 1)
                if delay is None:
                    # Either the market answered "nothing here" or the wire has
                    # had enough tries. Move the session on so the queue drains;
                    # the shortfall stays visible through coverage_pending.
                    changes.update(last_session=end.isoformat(), retry_at=None, retry_count=0)
                    if not result.get('failures') and not result.get('blocked_reason'):
                        changes['error'] = None
                    changes['next_at'] = (now + (time.monotonic() - started) + interval if interval else
                                          self._market_next(market, {**plan, **changes}, now))
                else:
                    retry = now + int(time.monotonic() - started) + delay
                    changes.update(next_at=retry, retry_at=retry,
                                   retry_count=0 if verdict == 'fact' else attempt + 1)
            else:
                changes.update(last_session=end.isoformat(), retry_at=None, retry_count=0)
                changes['next_at'] = (now + (time.monotonic() - started) + interval if interval else
                                      self._market_next(market, {**plan, **changes}, now))
        except Exception as error:
            verdict = retry_verdict(f'{type(error).__name__}: {error}')
            delay = (retry_delay(attempt + 1) if verdict == 'retry' else None) or RETRY_BASE
            retry = now + int(time.monotonic() - started) + delay
            changes.update(error=f'{type(error).__name__}: {error}', next_at=retry, retry_at=retry,
                           retry_count=attempt + 1 if verdict == 'retry' else 0)
        finally:
            with self._lock:
                running = self._market_running.pop((scope, target), {})
                if changes.get('last_outcome') == 'failed' and 'last_job_ids' not in changes and running.get('job_id'):
                    changes.update(last_job_id=running['job_id'], last_job_ids=[running['job_id']])
                if changes:
                    current = self._state('collection_schedules', key)
                    if current and target in current['targets']:
                        current['targets'][target].update(changes)
                        if not current['enabled']:
                            current['targets'][target]['next_at'] = None
                        self._state('collection_schedules', key, current)

    def cancel(self, job_id):
        """A job waiting to publish stops at once; a running one stops at its
        next batch boundary, because that is the only safe place to break."""
        job = self.status(job_id)
        state = job.get('status')
        if state == WAITING:
            return dict(self._transition(job, 'cancel', outcome='cancelled',
                                         error='collection stopped'))
        if state == RUNNING:
            self._cancelled.add(job_id)
        return dict(job)

    def status(self, job_id):
        if job_id in self._jobs:
            return dict(self._jobs[job_id])
        try:
            value = self._state('collection_jobs', job_id)
            if value is None:
                raise KeyError(job_id)
        except Exception as error:
            raise KeyError(job_id) from error
        self._jobs[job_id] = value
        return dict(value)

    def close(self):
        """Bounded, idempotent shutdown that never aborts the caller's chain.

        Raising here used to escape through the ASGI lifespan and stop every
        later port from closing — including the one holding the DuckDB lock.
        A stuck worker was therefore turned into a process that could not die.
        Workers are daemons: once the caller finishes its own cleanup, they end
        with the process. Report what stayed alive instead of throwing.
        """
        with self._lock:
            self._closed = True
            self._stop.set()
            self._cancelled.update(self._jobs)
            workers = [self._thread, self._fetch_thread, *self._workers.values()]
        deadline = time.monotonic() + 5
        for thread in workers:
            if thread is not None:
                thread.join(timeout=max(0, deadline - time.monotonic()))
        self._shutdown_stuck = [getattr(thread, 'name', 'worker') for thread in workers
                                if thread is not None and thread.is_alive()]
        while time.monotonic() < deadline:
            with self._lock:
                if not self._active:
                    return
            time.sleep(0.01)

    def start(self):
        if self._closed or self._thread is not None:
            raise RuntimeError("collection scheduler already started")
        now = time.time()
        with self._lock, self.data.transaction():
            for market in self.sources.describe().get('markets', ()):
                spec = market.get('collect')
                if not spec:
                    continue
                owner = spec.get('auto_with', market['scope'])
                plan = self._state('collection_schedules', 'market:' + owner)
                if plan is not None:
                    self._save_market_plan(market, plan['enabled'], now, startup=True)
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.wait(1):
            try:
                self._run_tick(time.time(), self._launch)
            except Exception as error:
                # One bad tick must not end the scheduler: before this, a single
                # rejected overlapping collection killed the thread for good.
                self._scheduler_error = f'{type(error).__name__}: {error}'
            else:
                self._scheduler_error = None

    def tick(self, at=None):
        self._run_tick(time.time() if at is None else at, lambda run, task, now: run(task, now))

    def _run_tick(self, now, dispatch):
        if not self._schedule_lock.acquire(blocking=False):
            return
        try:
            if not self._closed:
                self._tick(now, dispatch)
        finally:
            self._schedule_lock.release()

    def _launch(self, run, task, now):
        with self._lock:
            source = task['source_id']
            previous = self._workers.get(source)
            if self._closed or source in self._active or (previous and previous.is_alive()):
                return
            worker = threading.Thread(target=self._collect_slot, args=(run, task, now), daemon=True)
            worker.start()
            self._workers[source] = worker

    def _collect_slot(self, run, task, now):
        """Wait for a slot off the scheduler thread, then run one market tick.

        The wait is interruptible: ``close()`` sets ``_stop`` and joins every
        worker, so a queued worker must wake up without waiting for a slot that
        a long-running job may never release. Queueing is not running: no job is
        created until a slot is held, so the console cannot report a queued
        target as an active collection.
        """
        key = (task.get('market'), task.get('target'), task['source_id'])
        with self._lock:
            self._queued.add(key)
        acquired = False
        try:
            while not acquired and not self._stop.is_set():
                acquired = self._slots.acquire(timeout=0.2)
            # Waiting and running are different states. Drop the queue mark as
            # soon as a slot is held, so the console cannot count a running
            # job as queued while it is in flight.
            with self._lock:
                self._queued.discard(key)
            if acquired and not self._stop.is_set():
                run(task, now)
        finally:
            if acquired:
                self._slots.release()
            with self._lock:
                self._queued.discard(key)

    @staticmethod
    def _due(schedule, now):
        return schedule.get('next_at') is not None and schedule['next_at'] <= now

    def _waits_for_dependency(self, task, targets, now):
        dependency = task.get('depends_on')
        return dependency and (self._due(targets[dependency], now) or not targets[dependency].get('last_session'))

    def _work(self):
        # ``_active`` is the only proof that a source is actually collecting:
        # it is added when a job starts and discarded in its finally block.
        # ``_workers`` also holds threads waiting for a slot; counting those as
        # busy reports a queued source as "still running" long after its last
        # job finished. Queueing is not work, so it must not block a target.
        return self._market_running.copy(), self._active.copy()

    def _target_block(self, plan, name, now, running, busy):
        """What stops this target, in that order. Nothing is blocked while it runs.

        ``blocked_reason`` is what the *last* run said. Reporting it while a new
        run is in flight put one job under both headings — the console listed
        the daily target as collecting and blocked at the same time.
        """
        task = plan['targets'][name]
        if (plan['market'], name) in running:
            return None
        if self._due(task, now):
            if self._waits_for_dependency(task, plan['targets'], now):
                return 'waiting_for_dependency'
            if task['source_id'] in busy:
                return 'source_busy'
        return task.get('blocked_reason')

    def _tick(self, now, dispatch):
        for schedule in self._states('collection_schedules'):
            if not schedule.get('enabled'):
                continue
            if schedule.get('kind') == 'market':
                targets = schedule['targets']
                for target, task in targets.items():
                    if not self._due(task, now):
                        continue
                    if self._waits_for_dependency(task, targets, now):
                        continue
                    dispatch(self._tick_market, {**task, 'market': schedule['market'], 'target': target}, now)
            elif self._due(schedule, now):
                dispatch(self._tick_source, schedule, now)

    def _tick_source(self, schedule, now):
        source_id = schedule["source_id"]
        with self._lock:
            if self._closed or self._state('collection_schedules', source_id) != schedule:
                return
        request = dict(schedule.get("request", {}))
        if schedule.get("window_days", 0) and "start" in request and "end" in request:
            today = datetime.fromtimestamp(now, ZoneInfo("Asia/Shanghai")).date()
            request["start"] = (today - timedelta(days=schedule["window_days"])).isoformat()
            request["end"] = today.isoformat()
        request["source_id"] = source_id
        started = time.monotonic()
        changes = {"last_run_at": datetime.fromtimestamp(now).isoformat(), "blocked_reason": None}
        try:
            result = self.run(request)
            changes["last_job_id"] = result.get("job_id")
            changes["blocked_reason"] = result.get("blocked_reason")
            outcome = result["outcome"]
            error = None if outcome == 'succeeded' else (result.get("error") or outcome)
        except Exception as failure:
            error = f'{type(failure).__name__}: {failure}'
        interval = int(schedule.get("interval_seconds", 60))
        # A source-level poll must not spin at its own interval on an outage.
        # The ETF quote poll used to retry every 60 s through one dead proxy
        # address; a whole screen of "采集失败" was the same single failure.
        # A successful run clears the streak; a market fact ("nothing there")
        # is an answer and keeps the normal cadence. Only wire or shared-egress
        # failures escalate, with the same capped backoff market targets use.
        wire = changes["blocked_reason"] or (error and retry_verdict(error) == 'retry')
        if wire:
            attempt = int(schedule.get('failure_streak', 0)) + 1
            delay = max(interval, retry_delay(attempt) or RETRY_CAP)
            changes['failure_streak'] = min(attempt, RETRY_LIMIT + 1)
        else:
            # A market fact or an unknown local error keeps the old cadence;
            # only wire and shared-egress outages escalate.
            delay = min(300, interval) if error else interval
            changes['failure_streak'] = 0
        changes.update(error=error, next_at=now + int(time.monotonic() - started) + delay)
        with self._lock:
            if self._state('collection_schedules', source_id) == schedule:
                self._state('collection_schedules', source_id, {**schedule, **changes})

    def handle(self, operation, value):
        value = value if isinstance(value, dict) else {}
        if operation == "collection.sources":
            jobs = self._states('collection_jobs')
            return [self._source_view(source, jobs) for source in self.sources.list()]
        if operation == "collection.sync":
            request = dict(value.get("input", {}))
            request["source_id"] = value.get("id")
            return self.run(request)
        if operation == "collection.schedule":
            source_id = value["id"]
            self.sources.get(source_id)
            return self.schedule(source_id, value)
        if operation == "collection.job":
            return self.status(value["id"])
        if operation in {"collection.snapshot", "collection.evidence"}:
            source = self.sources.get(value["id"])
            evidence = operation == "collection.evidence"
            offset = value.get("index") if evidence else value.get("offset", 0)
            limit = 1 if evidence else value.get("limit", 50)
            scope = {name: value[name] for name in ("start", "end", "symbols", "keyword", "fields") if name in value}
            page = self.methods.records(source, offset, limit, **scope)
            if page is None:
                raise KeyError(source["id"])
            if not evidence:
                return {key: item for key, item in page.items() if key != "raw"}
            if not page["records"]:
                raise ValueError("invalid evidence index")
            return {"snapshot_id": page["snapshot_id"], "collected_at": page.get("collected_at"),
                    "request": page.get("request", {}), "record_index": offset,
                    "record": page["records"][0], "raw": page.get("raw", []),
                    "scope": page.get("scope", {}), "reviews": page.get("reviews", [])}
        if operation == "collection.start":
            return self._fetch_only(value)
        if operation == "collection.current":
            if self._current_job_id is None:
                return {"running": False, "status": "idle", "done": 0, "total": 0,
                        "rows": 0, "empty": 0, "failed": [], "current": "",
                        "finished_at": None, "error": None, "log": []}
            return self._fetch_view(self.status(self._current_job_id))
        if operation == "collection.stop":
            if self._current_job_id is None:
                return {"ok": False, "message": "no active collection task"}
            job = self.status(self._current_job_id)
            if job.get("status") not in (RUNNING, WAITING):
                return {"ok": False, "message": "collection task is not running", **self._fetch_view(job)}
            return {"ok": True, **self._fetch_view(self.cancel(self._current_job_id))}
        if operation == "collection.automatic":
            return self._market_status(value['market'])
        if operation == "collection.console":
            return self._console_view(value['market'])
        if operation == "collection.set_automatic":
            return self._market_plan(value['market'], value['enabled'])
        if operation == "collection.merge":
            return self._merge_current(value["dryRun"])
        if operation == "collection.merge_job":
            job = self.status(self._current_job_id) if self._current_job_id else {}
            return {"running": job.get('status') == RUNNING and job.get('phase') == 'publish',
                    "output": json.dumps(job.get('merge') or {}, ensure_ascii=False),
                    "error": job.get('error'), "started_at": job.get('started_at'),
                    "finished_at": job.get('finished_at')}
        if operation == "collection.repair":
            return self._doctor_fix(value["id"], value.get("max_tasks", 0))
        if operation == "collection.repair_job":
            return self._doctor_job()
        raise ValueError(f"unsupported collection operation: {operation}")



    def _doctor_fix(self, identity, max_tasks):
        plan = self._doctor_plan()
        item = next((row for row in plan if row.get("id") == identity), None)
        if item is None:
            raise KeyError(identity)
        if not item.get("fix"):
            raise ValueError("doctor item is not repairable")
        request = dict(item["fix"] if isinstance(item["fix"], dict) else {})
        if max_tasks:
            request["max_tasks"] = max_tasks
        return self._fetch_only(request)

    def _doctor_plan(self):
        return self.data.doctor_report()["items"]



    def _doctor_job(self):
        job = self.status(self._current_job_id) if self._current_job_id else None
        if job is None:
            return {"running": False, "issue": "", "stage": "", "verdict": None,
                    "verdicts": {}, "merge_output": "", "log": [], "finished_at": None,
                    "fetch": self._fetch_view({"status": None, "outcome": None, "job_id": "",
                                               "source_id": "", "finished_at": None,
                                               "records": 0, "error": None})}
        return {"running": job.get('status') == RUNNING, "issue": "",
                "stage": job.get('phase') or "", "verdict": job.get('outcome'),
                "verdicts": {}, "merge_output": "", "log": [],
                "finished_at": job.get('finished_at'), "fetch": self._fetch_view(job)}



    def _source_view(self, source, jobs=()):
        source_id = source["id"]
        job = None
        for item in jobs if jobs else self._states('collection_jobs'):
            if item.get("source_id") == source_id:
                if job is None or (item.get('started_at') or '') > (job.get('started_at') or ''):
                    job = item
        try:
            schedule = self._state('collection_schedules', source_id)
            if schedule is None:
                raise KeyError(source_id)
        except Exception:
            schedule = None
        if source_id in self._records_cache:
            summary, records, integrity_error = self._records_cache[source_id]
        else:
            try:
                snapshot = self.methods.records(source, 0, 0, include_audit=False)
                summary = None if snapshot is None else {
                    key: snapshot.get(key) for key in
                    ("snapshot_id", "collected_at", "data_as_of", "scope")
                }
                records = 0 if snapshot is None else snapshot.get("records_count", len(snapshot.get("records", [])))
                integrity_error = None
            except Exception as error:
                summary, records, integrity_error = None, 0, str(error)
            self._records_cache[source_id] = (summary, records, integrity_error)
        return {
            "id": source_id, "name": source["name"], "frequency": source["frequency"],
            "defaults": deepcopy(source["defaults"]), "job": job,
            "schedule": schedule, "integrity_error": integrity_error,
            "snapshot": summary, "records": records,
        }
