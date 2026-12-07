"""Independent monitoring of standard timestamped observations."""
from collections import Counter, defaultdict
from datetime import datetime, time, timezone
from math import isfinite
from statistics import median
from time import monotonic
from zoneinfo import ZoneInfo

from protocol import DataError, SQLQuery


def turnover(rows, now, *, sessions, timezone_name, window_days=20, min_samples=5,
             threshold=3, tolerance_seconds=300):
    """Compare cumulative turnover with earlier sessions at the same time."""
    zone = ZoneInfo(timezone_name)
    sessions = sorted(set(sessions))
    observations = []
    for row in rows:
        at = datetime.fromisoformat(row['data_at'])
        if at.tzinfo is None:
            raise ValueError('quote timestamp must include its timezone')
        if at > now:
            raise ValueError('quote timestamp is in the future')
        for field in ('amount', 'volume', 'price'):
            value = row.get(field)
            if value is not None and (isinstance(value, bool) or not isfinite(value) or value < 0):
                raise ValueError('quote values must be finite and non-negative')
        stamp = at.astimezone(zone)
        if stamp.date().isoformat() in sessions:
            observations.append((stamp, row))
    empty = dict(at=None, price=None, volume=None, amount=None, baseline=None,
                 ratio=None, samples=0, status='unavailable')
    if not observations:
        return empty
    observations.sort(key=lambda item: item[0])
    at, latest = observations[-1]
    result = {**empty, 'at': latest['data_at'],
              **{key: latest.get(key) for key in ('price', 'volume', 'amount')}}
    if latest.get('amount') is None:
        return result
    prior = {}
    eligible = {day for day in sessions if day < at.date().isoformat()}
    eligible = set(sorted(eligible)[-window_days:])
    for stamp, row in observations:
        if stamp.date().isoformat() not in eligible or row.get('amount') is None:
            continue
        same_time = datetime.combine(stamp.date(), at.timetz())
        delta = (same_time - stamp).total_seconds()
        if 0 <= delta <= tolerance_seconds:
            prior[stamp.date()] = row['amount']
    days = sorted(prior, reverse=True)
    values = [prior[day] for day in days]
    baseline = median(values) if values else None
    result.update(samples=len(values), baseline=baseline, status='insufficient')
    if len(values) >= min_samples and baseline is not None and baseline > 0:
        ratio = latest['amount'] / baseline
        result.update(ratio=ratio, status='surge' if ratio >= threshold else 'normal')
    if (now - at).total_seconds() > tolerance_seconds:
        result['status'] = 'stale'
    return result


class Radar:
    """Read data and return indicators through its own module port."""

    def __init__(self, data):
        self.data = data
        self._last_scan = None
        self._flow_cache = None
        # The intraday scan hits a remote provider (Baostock) and is slow. Cache
        # per session so opening the radar costs one fetch per day, not one per
        # render — this is the "scan once a day, keep only the verdict" idea.
        self._intraday_cache = {}
        # VIX is a public daily series; one fetch per process day is enough.
        self._vix_cache = None

    def _vix(self):
        """Market risk regime from FRED's VIXCLS, the official Cboe close.

        VIX is context, not a fourth national-team criterion, and a stream, not
        an asset: fetch the public series, score it in memory, cache for the
        day, write nothing. Percentile uses `bisect` over ~250 numbers — the
        whole point is that no 21 GB catalog is opened for a public series.
        """
        from bisect import bisect_right
        from datetime import date as _date, timedelta as _delta

        today = datetime.now(ZoneInfo('Asia/Shanghai')).date()
        if self._vix_cache is not None and self._vix_cache[0] == today:
            return self._vix_cache[1]
        unavailable = {'state': 'unavailable', 'as_of': None, 'watermark': None,
                       'level': None, 'pct': None, 'change': None, 'regime': '未知',
                       'days': [], 'available': False}
        try:
            from collect.methods import FredSeries
            packet = FredSeries({}).collect({
                'codes': ['fred.vixcls'],
                'start': (today - _delta(days=400)).isoformat(),
                'end': today.isoformat(), 'fields': ['close']})
        except Exception:
            self._vix_cache = (today, unavailable)
            return unavailable
        points = [(row['date'], float(row['close'])) for row in packet['records']]
        points.sort()
        if not points:
            self._vix_cache = (today, unavailable)
            return unavailable
        closes = [value for _, value in points]
        # A trailing year of observations is the reference distribution; the
        # current level's rank in it is comparable across volatility regimes.
        year = closes[-250:]
        ranked = sorted(year)
        pct = bisect_right(ranked, closes[-1]) / len(ranked)
        change = closes[-1] - closes[-2] if len(closes) > 1 else None
        if pct >= 0.90 or closes[-1] >= 30:
            regime = '高波动'
        elif pct <= 0.20:
            regime = '低波动'
        else:
            regime = '常态'
        # Only the recent tail is carried to the UI; the rest of the series is
        # discarded after scoring.
        tail = [{'date': day, 'close': value,
                 'pct': bisect_right(ranked, value) / len(ranked)}
                for day, value in points[-40:]]
        result = {'state': 'signal' if regime == '高波动' else 'clear',
                  'as_of': points[-1][0], 'watermark': points[-1][0],
                  'level': closes[-1], 'pct': pct, 'change': change,
                  'regime': regime, 'days': tail, 'available': True}
        self._vix_cache = (today, result)
        return result

    def _reference(self, source_id):
        sources = {source['id']: source for source in self.data.registry()['sources']}
        source = sources.get(source_id)
        if source is None:
            return None
        try:
            reference = self.data.source(source.get('storage_id', source['id']), 'records')
        except DataError as error:
            if error.code != 'missing':
                raise
            return None
        return reference

    def _rows(self, source_id):
        reference = self._reference(source_id)
        return self.data.table(reference).to_pylist() if reference else []

    def _quotes(self, rule, codes, start, sessions, now):
        reference = self._reference(rule['source'])
        if reference is None:
            return []
        if not reference.startswith('lake:'):
            raise ValueError('radar quotes require a standard table')
        table = '"' + reference[5:].replace('"', '""') + '"'
        marks = ','.join('?' for _ in codes)
        days = ','.join('?' for _ in sessions)
        sql = f'''WITH observed AS (
            SELECT *, timezone(?, cast(data_at AS TIMESTAMPTZ)) AS local_at
            FROM {table} WHERE code IN ({marks}) AND data_at >= ?
            AND cast(data_at AS TIMESTAMPTZ) <= cast(? AS TIMESTAMPTZ)),
        observations AS (
            SELECT * FROM observed WHERE cast(local_at AS DATE) IN ({days})),
        clocks AS (
            SELECT *, date_diff('second', date_trunc('day', local_at), local_at) AS clock
            FROM observations),
        latest AS (
            SELECT code, arg_max(clock, cast(data_at AS TIMESTAMPTZ)) AS clock,
                   max(cast(local_at AS DATE)) AS day
            FROM clocks GROUP BY code),
        comparable AS (
            SELECT o.*, row_number() OVER (
                PARTITION BY o.code, cast(o.local_at AS DATE)
                ORDER BY cast(o.data_at AS TIMESTAMPTZ) DESC) AS position
            FROM clocks o JOIN latest l ON o.code = l.code
            WHERE l.clock - o.clock BETWEEN 0 AND ?
              AND (cast(o.local_at AS DATE) = l.day OR o.amount IS NOT NULL))
        SELECT code, data_at, price, volume, amount FROM comparable WHERE position = 1'''
        return self.data.scan(SQLQuery(sql, (rule['timezone'], *codes, start, now.isoformat(), *sessions,
                                            rule['tolerance_seconds']))).table.to_pylist()

    def _daily_reference(self, source_id='etf_daily'):
        """Standard bar table behind the registered daily ETF source."""
        sources = {source['id']: source for source in self.data.registry()['sources']}
        source = sources.get(source_id)
        if source is None:
            return None
        try:
            return self.data.source(source.get('storage_id', source['id']), 'bars')
        except DataError as error:
            if error.code == 'missing':
                return None
            raise

    def _flow(self, *, day='', q='', limit=100, min_ratio=None, min_amount=None,
              min_breadth=None):
        """Daily broad-based ETF buying, detected by cross-sectional breadth.

        A single fund tripling its own baseline is not a national-team signal:
        sustained buying lifts that baseline until a record turnover registers
        as only 1.7x, while a thinly traded fund spikes 12x on noise. The state
        buys a basket, so the signal is how many core funds surge *together* on
        one day. A day qualifies when at least `min_breadth` watched funds clear
        both an absolute turnover floor and a soft multiple of their own twenty
        session median. Only funds on qualifying days are returned.
        """
        rule = next((r for r in self.data.registry().get('radars', [])
                     if r.get('id') == 'national_team'), {})
        if min_ratio is None:
            min_ratio = rule.get('min_ratio', 3)
        if min_amount is None:
            min_amount = rule.get('min_amount', 1e8)
        if min_breadth is None:
            min_breadth = rule.get('min_breadth', 1)
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError('radar flow limit must be between 1 and 500')
        if not isinstance(min_ratio, (int, float)) or isinstance(min_ratio, bool) \
                or not isfinite(min_ratio) or min_ratio <= 1:
            raise ValueError('radar flow ratio must be greater than 1')
        if not isinstance(min_amount, (int, float)) or isinstance(min_amount, bool) \
                or not isfinite(min_amount) or min_amount < 0:
            raise ValueError('radar flow amount floor must be non-negative')
        if type(min_breadth) is not int or min_breadth < 1:
            raise ValueError('radar flow breadth must be a positive integer')
        if not isinstance(day, str) or not isinstance(q, str):
            raise ValueError('radar flow filters must be text')
        empty = {'as_of': None, 'watermark': None, 'state': 'unavailable',
                 'items': [], 'available': False,
                 'limit': limit, 'min_ratio': min_ratio, 'min_amount': min_amount,
                 'min_breadth': min_breadth}
        bars = self._daily_reference()
        catalogue = self._reference('etf_catalogue')
        if bars is None or catalogue is None:
            return empty
        if not bars.startswith('lake:') or not catalogue.startswith('lake:'):
            raise ValueError('radar flow requires standard tables')
        bar_table = '"' + bars[5:].replace('"', '""') + '"'
        cat_table = '"' + catalogue[5:].replace('"', '""') + '"'
        # A national-team signal is only meaningful for the broad-based ETFs
        # the state actually buys. Without a configured watchlist the radar
        # falls back to every tracked fund (keeps older deployments working).
        watchlist = rule.get('codes')
        if watchlist is not None and (not isinstance(watchlist, list) or not watchlist
                                      or not all(isinstance(code, str) and code for code in watchlist)):
            raise ValueError('national team radar watchlist must be non-empty code list')
        # Watermark is how far the data actually reaches — the answer to "has
        # the radar scanned up to today, or only up to the last signal?". It is
        # independent of any signal: a quiet day still advances the watermark.
        # Without it, an empty result cannot tell "scanned, nothing found" from
        # "never scanned" (the known / absent / unknown distinction).
        water_sql = f'SELECT max(cast(date AS DATE)) AS day FROM {bar_table} WHERE amount IS NOT NULL'
        water_values = []
        if watchlist is not None:
            marks = ','.join('?' for _ in watchlist)
            water_sql += f' AND code IN ({marks})'
            water_values.extend(watchlist)
        water = self.data.scan(SQLQuery(water_sql, tuple(water_values))).table.to_pylist()
        raw_day = water[0]['day'] if water else None
        watermark = raw_day.isoformat() if hasattr(raw_day, 'isoformat') else (
            str(raw_day) if raw_day is not None else None)
        # The watchlist and day filter define the cross-section used to score
        # each day; a name query only narrows display, never the breadth count.
        scope = []
        scope_values = []
        if watchlist is not None:
            marks = ','.join('?' for _ in watchlist)
            scope.append(f'code IN ({marks})')
            scope_values.extend(watchlist)
        if day:
            scope.append('d = cast(? AS DATE)')
            scope_values.append(day)
        scope_clause = ' AND ' + ' AND '.join(scope) if scope else ''
        name_clause = ''
        name_values = []
        if q:
            needle = '%' + q.strip().casefold() + '%'
            name_clause = ' AND (f.code ILIKE ? OR f.code_name ILIKE ?)'
            name_values.extend((needle, needle))
        sql = f'''WITH bars AS (
                SELECT code, cast(date AS DATE) AS d, amount
                FROM {bar_table} WHERE amount IS NOT NULL),
            scored AS (
                SELECT code, d, amount,
                    median(amount) OVER (PARTITION BY code ORDER BY d
                        ROWS BETWEEN 21 PRECEDING AND 2 PRECEDING) AS baseline,
                    count(amount) OVER (PARTITION BY code ORDER BY d
                        ROWS BETWEEN 21 PRECEDING AND 2 PRECEDING) AS samples
                FROM bars),
            named AS (
                SELECT s.*, c.code_name FROM scored s
                LEFT JOIN {cat_table} c ON c.code = s.code),
            scoped AS (
                SELECT * FROM named WHERE samples >= 5 AND baseline > 0{scope_clause}),
            flagged AS (
                SELECT *, CASE WHEN amount >= ? AND amount >= baseline * ?
                    THEN 1 ELSE 0 END AS active FROM scoped),
            breadth AS (
                SELECT d, SUM(active) AS active_count FROM flagged GROUP BY d)
            SELECT f.code, f.code_name, f.d, f.amount, f.baseline, f.samples,
                f.amount / f.baseline AS ratio, b.active_count AS active_count
            FROM flagged f JOIN breadth b ON f.d = b.d
            WHERE f.active = 1 AND b.active_count >= ?{name_clause}
            ORDER BY f.d DESC, f.amount DESC LIMIT ?'''
        # Order: scope (watchlist/day), amount floor, soft ratio, breadth,
        # optional name query, row limit.
        rows = self.data.scan(SQLQuery(sql, (
            *scope_values, min_amount, min_ratio, min_breadth, *name_values, limit,
        ))).table.to_pylist()
        items = [{
            'date': row['d'].isoformat() if hasattr(row['d'], 'isoformat') else str(row['d']),
            'code': row['code'], 'name': row['code_name'] or row['code'],
            'amount': float(row['amount']), 'baseline': float(row['baseline']),
            'ratio': float(row['ratio']), 'samples': int(row['samples']),
            'active_count': int(row['active_count']),
        } for row in rows]
        # Three evidence states, never collapsed into one "as_of":
        #   signal    -> checked, something was found
        #   clear     -> checked through `watermark`, nothing qualified
        #   unavailable -> no data to check at all (watermark is None)
        # "clear" is the answer to "why is it still on the 27th?": it was
        # scanned past the 27th; no new basket surged after that date.
        if watermark is None:
            state = 'unavailable'
        elif items:
            state = 'signal'
        else:
            state = 'clear'
        return {'as_of': items[0]['date'] if items else None, 'watermark': watermark,
                'state': state, 'items': items, 'available': True,
                'limit': limit, 'min_ratio': min_ratio,
                'min_amount': min_amount, 'min_breadth': min_breadth}

    def _flow_summary(self):
        """Compact reading for the console card, cached at human speed."""
        now = monotonic()
        if self._flow_cache is not None and now - self._flow_cache[0] < 60:
            return self._flow_cache[1]
        try:
            flow = self._flow(limit=500)
            items = flow['items']
            day = items[0]['date'] if items else None
            top = items[0] if items else None
            summary = {
                'error': None, 'day': day, 'watermark': flow['watermark'],
                'state': flow['state'],
                'count': sum(item['date'] == day for item in items) if day else 0,
                'amount': sum(item['amount'] for item in items if item['date'] == day) if day else 0,
                'top': None if top is None else {
                    'code': top['code'], 'name': top['name'], 'ratio': top['ratio'],
                },
            }
        except Exception as error:
            summary = {'error': str(error)[:200], 'day': None, 'watermark': None,
                       'state': 'unavailable', 'count': 0, 'amount': 0, 'top': None}
        self._flow_cache = (now, summary)
        return summary

    def _intraday(self, *, day='', codes=None):
        """Scan one session's 5-minute bars for a concentrated buying burst.

        This is a derived signal: Baostock serves historical minute bars on
        demand, so nothing is stored locally and the 21 GB catalog is never
        opened. Each ETF is scored before the next is fetched (O(one day) memory)
        and only the verdict survives. Results are cached per day.
        """
        from datetime import date as _date, timedelta as _delta
        from collect.methods import BaostockDaily
        from collect.intraday import analyse, WATCHLIST

        if not isinstance(day, str):
            raise ValueError('radar intraday day must be a date string')
        if not day:
            today = datetime.now(ZoneInfo('Asia/Shanghai')).date()
            while today.weekday() >= 5:
                today -= _delta(days=1)
            day = today.isoformat()
        try:
            _date.fromisoformat(day)
        except ValueError as error:
            raise ValueError('radar intraday day must be ISO YYYY-MM-DD') from error
        cached = self._intraday_cache.get(day)
        if cached is not None:
            return cached

        # The daily verdict already names the funds that surged; the drill-down
        # only needs their minute bars, not a second full basket scan. This is
        # the difference between 12 provider calls and usually 5–8.
        basket = list(WATCHLIST)
        if codes is None:
            codes = basket
        elif not isinstance(codes, list) or not codes \
                or any(code not in basket for code in codes):
            raise ValueError('radar intraday codes must be a subset of the watchlist')
        codes = list(codes)
        handler = BaostockDaily({'params': {'interval': 0.05, 'retries': 1}})
        request = {'codes': codes, 'start': day, 'end': day,
                   'frequency': '5', 'adjustflag': '3',
                   'fields': ['date', 'time', 'code', 'close', 'volume', 'amount']}
        try:
            packet = handler.collect(request)
        except Exception as error:
            return {'date': day, 'signal': False, 'as_of': None,
                    'watermark': day, 'state': 'unavailable', 'items': [],
                    'available': True, 'burst_count': 0, 'scored_count': 0,
                    'min_breadth': 5, 'error': str(error)[:160]}
        by_code = {}
        for row in packet['records']:
            if row.get('amount') is not None:
                by_code.setdefault(row['code'], []).append(row)
        items = []
        for code in codes:
            rows = by_code.get(code, [])
            if len(rows) < 40:
                continue
            result = analyse([float(r['amount']) for r in rows])
            if result['burst']:
                start = result['residual_window_start']
                ordered = sorted(rows, key=lambda row: row['time'])
                position = {row['time']: index for index, row in enumerate(ordered)}
                items.append({
                    'date': day, 'code': code, 'name': code,
                    'at': rows[start]['time'],
                    'amount': result['total_amount'],
                    'ratio': 1 + result['residual_window_share'],
                    'baseline': None, 'samples': len(rows),
                    'residual_share': result['residual_window_share'],
                    'status': 'surge',
                    # The burst verdict is only a summary. Carry the underlying
                    # 5-minute line so the reader can see where the buying
                    # actually landed instead of trusting a single number.
                    'series': [{'at': row['time'], 'amount': float(row['amount']),
                                'close': float(row['close']) if row.get('close') is not None else None}
                               for row in ordered],
                    'window': [position[rows[start]['time']],
                               position[rows[start]['time']] + result['window_buckets']],
                })
        items.sort(key=lambda item: item['residual_share'], reverse=True)
        scored = sum(1 for code in codes if len(by_code.get(code, [])) >= 40)
        verdict = {
            'date': day, 'signal': len(items) >= 5,
            'as_of': day if items else None,
            'watermark': day,
            'state': 'signal' if len(items) >= 5 else ('clear' if scored else 'unavailable'),
            'items': items, 'available': True,
            'burst_count': len(items), 'scored_count': scored,
            'min_breadth': 5,
        }
        self._intraday_cache[day] = verdict
        return verdict

    def _daily(self, *, days=40, min_ratio=None, min_amount=None, min_breadth=None):
        """One verdict per day: did a basket surge, why, and where it ranked.

        This is the L3 conclusion layer. The three variables (daily breadth,
        live quotes, 5-minute concentration) stay separate operations as
        evidence; this method collapses the daily one into a single timeline so
        a reader never has to stitch three tabs together. The trailing-year
        percentile is computed by DuckDB's own list window, not a Python loop.
        """
        rule = next((r for r in self.data.registry().get('radars', [])
                     if r.get('id') == 'national_team'), {})
        if min_ratio is None:
            min_ratio = rule.get('min_ratio', 3)
        if min_amount is None:
            min_amount = rule.get('min_amount', 1e8)
        if min_breadth is None:
            min_breadth = rule.get('min_breadth', 1)
        if type(days) is not int or not 1 <= days <= 120:
            raise ValueError('radar daily days must be between 1 and 120')
        if not isinstance(min_ratio, (int, float)) or isinstance(min_ratio, bool) \
                or not isfinite(min_ratio) or min_ratio <= 1:
            raise ValueError('radar daily ratio must be greater than 1')
        if not isinstance(min_amount, (int, float)) or isinstance(min_amount, bool) \
                or not isfinite(min_amount) or min_amount < 0:
            raise ValueError('radar daily amount floor must be non-negative')
        if type(min_breadth) is not int or min_breadth < 1:
            raise ValueError('radar daily breadth must be a positive integer')
        empty = {'state': 'unavailable', 'watermark': None, 'as_of': None,
                 'days': [], 'available': False, 'min_breadth': min_breadth}
        bars = self._daily_reference()
        catalogue = self._reference('etf_catalogue')
        if bars is None or catalogue is None:
            return empty
        if not bars.startswith('lake:') or not catalogue.startswith('lake:'):
            raise ValueError('radar daily requires standard tables')
        bar_table = '"' + bars[5:].replace('"', '""') + '"'
        cat_table = '"' + catalogue[5:].replace('"', '""') + '"'
        watchlist = rule.get('codes')
        if watchlist is not None and (not isinstance(watchlist, list) or not watchlist
                                      or not all(isinstance(code, str) and code for code in watchlist)):
            raise ValueError('national team radar watchlist must be non-empty code list')
        codes = list(watchlist) if watchlist is not None else []
        marks = ','.join('?' for _ in codes)
        code_clause = f' AND code IN ({marks})' if codes else ''
        water_sql = f'SELECT max(cast(date AS DATE)) AS day FROM {bar_table} WHERE amount IS NOT NULL{code_clause}'
        water = self.data.scan(SQLQuery(water_sql, tuple(codes))).table.to_pylist()
        raw_day = water[0]['day'] if water else None
        watermark = raw_day.isoformat() if hasattr(raw_day, 'isoformat') else (
            str(raw_day) if raw_day is not None else None)
        if watermark is None:
            return empty
        # `history` holds the prior 250 sessions of this fund's own turnover.
        # `list_count(list_filter(...)) / list_count(history)` is the fraction
        # of that year a day did not exceed — DuckDB does the work in-engine.
        sql = f'''WITH bars AS (
                SELECT code, cast(date AS DATE) AS d, amount
                FROM {bar_table} WHERE amount IS NOT NULL{code_clause}),
            scored AS (
                SELECT code, d, amount,
                    median(amount) OVER (PARTITION BY code ORDER BY d
                        ROWS BETWEEN 21 PRECEDING AND 2 PRECEDING) AS baseline,
                    count(amount) OVER (PARTITION BY code ORDER BY d
                        ROWS BETWEEN 21 PRECEDING AND 2 PRECEDING) AS samples,
                    list(amount) OVER (PARTITION BY code ORDER BY d
                        ROWS BETWEEN 250 PRECEDING AND 1 PRECEDING) AS history
                FROM bars),
            ranked AS (
                SELECT *, CASE WHEN history IS NULL OR list_count(history) = 0 THEN NULL
                    ELSE list_count(list_filter(history, x -> x <= amount)) * 1.0
                        / list_count(history) END AS year_pct
                FROM scored),
            named AS (
                SELECT r.*, c.code_name FROM ranked r
                LEFT JOIN {cat_table} c ON c.code = r.code),
            eligible AS (
                SELECT * FROM named WHERE samples >= 5 AND baseline > 0),
            flagged AS (
                SELECT *, CASE WHEN amount >= ? AND amount >= baseline * ?
                    THEN 1 ELSE 0 END AS active, amount / baseline AS ratio
                FROM eligible),
            recent AS (
                SELECT DISTINCT d FROM bars ORDER BY d DESC LIMIT ?),
            by_day AS (
                SELECT d, count(*) AS scored, sum(active) AS active_count,
                    sum(CASE WHEN active = 1 THEN amount ELSE 0 END) AS total_amount
                FROM flagged GROUP BY d)
            SELECT f.code, f.code_name, f.d, f.amount, f.baseline, f.ratio,
                f.year_pct, f.active, b.scored, b.active_count, b.total_amount
            FROM flagged f JOIN by_day b ON f.d = b.d JOIN recent r ON r.d = f.d
            ORDER BY f.d DESC, f.active DESC, f.amount DESC'''
        rows = self.data.scan(SQLQuery(sql, (*codes, min_amount, min_ratio, days))).table.to_pylist()
        grouped = {}
        for row in rows:
            day = row['d'].isoformat() if hasattr(row['d'], 'isoformat') else str(row['d'])
            entry = grouped.setdefault(day, {
                'date': day, 'verdict': 'clear', 'reason': '', 'funds': [],
                'active_count': int(row['active_count']), 'scored': int(row['scored']),
                'total_amount': float(row['total_amount']),
            })
            if entry['active_count'] >= min_breadth:
                entry['verdict'] = 'signal'
            entry['funds'].append({
                'code': row['code'], 'name': row['code_name'] or row['code'],
                'amount': float(row['amount']), 'baseline': float(row['baseline']),
                'ratio': float(row['ratio']),
                'year_pct': float(row['year_pct']) if row['year_pct'] is not None else None,
                'active': bool(row['active']),
            })
        timeline = []
        for day in sorted(grouped, reverse=True):
            entry = grouped[day]
            funds = entry['funds']
            active = [fund for fund in funds if fund['active']]
            ranked = max(active, key=lambda fund: fund['ratio']) if active else (
                max(funds, key=lambda fund: fund['amount']) if funds else None)
            if entry['verdict'] == 'signal':
                detail = (f"最高 {ranked['name']} {ranked['ratio']:.1f}×"
                          if ranked else '')
                if ranked and ranked['year_pct'] is not None:
                    detail += f"，位于近一年 {ranked['year_pct']:.0%} 分位"
                entry['reason'] = (f"{entry['active_count']}/{entry['scored']} 只核心宽基同步放量，"
                                   f"合计 {entry['total_amount'] / 1e8:.1f} 亿；{detail}。"
                                   '放量是疑点，是否集中买入需看分时证据。')
            else:
                entry['reason'] = (f"{entry['active_count']}/{entry['scored']} 只达到放量阈值，"
                                   f"未达 {min_breadth} 只同步门槛。")
            timeline.append(entry)
        signals = [entry['date'] for entry in timeline if entry['verdict'] == 'signal']
        return {'state': 'signal' if signals else 'clear', 'watermark': watermark,
                'as_of': max(signals) if signals else None, 'days': timeline,
                'available': True, 'min_breadth': min_breadth}

    def handle(self, operation, value):
        if operation == 'radar.daily':
            fields = {'days', 'min_ratio', 'min_amount', 'min_breadth'}
            if not isinstance(value, dict) or set(value) - fields:
                raise ValueError('radar daily accepts days, min_ratio, min_amount and min_breadth')
            return self._daily(
                days=value.get('days', 40), min_ratio=value.get('min_ratio'),
                min_amount=value.get('min_amount'), min_breadth=value.get('min_breadth'))
        if operation == 'radar.vix':
            if value not in (None, {}):
                raise ValueError('radar vix accepts no inputs')
            return self._vix()
        if operation == 'radar.intraday':
            fields = {'day', 'codes'}
            if not isinstance(value, dict) or set(value) - fields:
                raise ValueError('radar intraday accepts day and codes')
            return self._intraday(day=value.get('day', ''), codes=value.get('codes'))
        if operation == 'radar.flow':
            fields = {'day', 'q', 'limit', 'min_ratio', 'min_amount', 'min_breadth'}
            if not isinstance(value, dict) or set(value) - fields:
                raise ValueError('radar flow accepts day, q, limit, min_ratio, min_amount and min_breadth')
            return self._flow(
                day=value.get('day', ''), q=value.get('q', ''),
                limit=value.get('limit', 100), min_ratio=value.get('min_ratio'),
                min_amount=value.get('min_amount'),
                min_breadth=value.get('min_breadth'))
        if operation != 'radar.scan':
            raise ValueError('unsupported radar operation: ' + operation)
        if not isinstance(value, dict) or set(value) - {'q'}:
            raise ValueError('radar scan accepts a text query')
        query = value.get('q', '')
        if not isinstance(query, str):
            raise ValueError('radar query must be text')
        query = query.strip().casefold()
        if query:
            return self._scan(query)
        try:
            result = self._scan(query)
        except Exception as error:
            self._last_scan = (datetime.now(timezone.utc).isoformat(), None, None, str(error)[:200])
            raise
        counts = Counter(item['status'] for item in result['items'])
        self._last_scan = (datetime.now(timezone.utc).isoformat(), result['as_of'], counts, None)
        return result

    def console(self):
        flow = self._flow_summary()
        # Always show how far the data reaches. Without a watermark a quiet
        # radar is indistinguishable from one that never ran — the exact
        # "still on the 27th?" ambiguity this fixes.
        if flow['error'] is not None:
            level, summary = 'error', '雷达数据读取失败'
            facts = [{'label': '错误', 'value': flow['error']}]
        elif flow['state'] == 'unavailable':
            level, summary = 'warn', '数据未入库，尚未扫描'
            facts = [{'label': '扫描状态', 'value': '尚未扫描'}]
        elif flow['day'] is None:
            level, summary = 'idle', f"已扫描至 {flow['watermark']} · 无国家队信号"
            facts = [
                {'label': '扫描状态', 'value': '已扫描，无信号'},
                {'label': '数据水位', 'value': flow['watermark']},
            ]
        else:
            level = 'ok'
            summary = f"{flow['day']} · {flow['count']} 只 ETF 放量（已扫描至 {flow['watermark']}）"
            top = flow['top']
            facts = [
                {'label': '扫描状态', 'value': '已扫描，有信号'},
                {'label': '数据水位', 'value': flow['watermark']},
                {'label': '信号日期', 'value': flow['day']},
                {'label': '放量 ETF', 'value': flow['count']},
                {'label': '合计成交额', 'value': flow['amount']},
                {'label': '最高放大', 'value': f"{top['name']} · {top['ratio']:.1f}×"},
            ]
        # A console is read once a second. The log is history, so the event
        # needs the time of the signal, not the time somebody looked at it.
        at = (flow['watermark'] or flow['day']) + 'T00:00:00+08:00' if (
            flow['watermark'] or flow['day']) else (
            self._last_scan[0] if self._last_scan else '')
        events = [{'at': at, 'label': '国家队雷达',
                   'detail': flow['error'] or summary, 'level': level}]
        return [{'key': 'radar', 'label': '国家队雷达', 'level': level, 'summary': summary,
                 'facts': facts, 'events': events, 'detail': 'radar.flow'}]

    def _scan(self, query):
        now = datetime.now(timezone.utc)
        items = []
        with self.data.transaction(readonly=True):
            rules = self.data.registry().get('radars', [])
            # Only intraday rules carry a quotes source and baseline settings.
            # Daily rules (e.g. national_team) are handled by radar.flow and
            # must not be fed into the intraday scanner.
            rules = [rule for rule in rules
                     if all(key in rule for key in (
                         'source', 'catalogue', 'name_field', 'calendar', 'timezone',
                         'window_days', 'min_samples', 'threshold', 'tolerance_seconds'))]
            for rule in rules:
                params = {key: rule[key] for key in (
                    'window_days', 'min_samples', 'threshold', 'tolerance_seconds')}
                if (type(params['window_days']) is not int or params['window_days'] < 1
                        or type(params['min_samples']) is not int
                        or not 1 <= params['min_samples'] <= params['window_days']
                        or not isinstance(params['threshold'], (int, float))
                        or not isfinite(params['threshold']) or params['threshold'] <= 1
                        or type(params['tolerance_seconds']) is not int
                        or params['tolerance_seconds'] < 1):
                    raise ValueError('radar baseline settings are invalid')
                catalogue = self._rows(rule['catalogue'])
                if any(not isinstance(row.get(rule['name_field']), str)
                       or not row[rule['name_field']].strip() for row in catalogue):
                    raise ValueError('radar catalogue names must be non-empty text')
                calendar = self.data.object(rule['calendar'])
                today = now.astimezone(ZoneInfo(rule['timezone'])).date().isoformat()
                sessions = [day for day in calendar['sessions'] if day <= today]
                recent = sessions[-(params['window_days'] + 1):]
                selected = {row['code']: row[rule['name_field']] for row in catalogue
                            if not query or query in row['code'].casefold()
                            or query in str(row.get(rule['name_field'], '')).casefold()}
                grouped = defaultdict(list)
                if selected and recent:
                    start = datetime.combine(datetime.fromisoformat(recent[0]).date(), time(),
                                             ZoneInfo(rule['timezone'])).astimezone(timezone.utc)
                    rows = self._quotes(rule, tuple(selected), start.isoformat(), recent, now)
                    for row in rows:
                        grouped[row['code']].append(row)
                for code, name in selected.items():
                    result = turnover(grouped[code], now, sessions=recent,
                                      timezone_name=rule['timezone'], **params)
                    items.append({'code': code, 'name': name, **result})
        items.sort(key=lambda row: (row['status'] not in ('surge', 'normal'),
                                   row['ratio'] is None, -(row['ratio'] or 0), row['code']))
        stamps = [row['at'] for row in items if row['at']]
        return {'as_of': max(stamps, key=datetime.fromisoformat) if stamps else None, 'items': items,
                'min_samples': rules[0]['min_samples'] if rules else 5,
                'window_days': rules[0]['window_days'] if rules else 20,
                'threshold': rules[0]['threshold'] if rules else 3}
