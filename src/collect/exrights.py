"""全市场除权名单：一次分页请求，抵得上一整天的逐只确认。

复权因子只有在除权日才变化，可一只股票一年下来也就两三次。逐只询问"你到今天
为止有没有新的除权"要 5,500 次往返，而回答绝大多数是"没有"。交易所与数据商的
标准做法正好相反：每天发一份公司行为清单，一次覆盖全市场。这里就是那份清单。

清单回答的是**负面问题**——"这几天没有别的股票除权了"——所以每一天都要落一行，
哪怕当天 0 个事件。缺失的一天不能被当成"没有事件"，只能被当成"没查过"。
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

REPORT = 'RPT_SHAREBONUS_DET'
ENDPOINT = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
PAGE_SIZE = 500
TIMEOUT = 30


def _get(url):
    request = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        return json.loads(response.read().decode('utf-8'))


def market_code(code):
    """Exchange prefix for a six digit A-share code, or ``None`` outside Shanghai
    and Shenzhen (the two markets this dataset declares)."""
    code = str(code).strip()
    if len(code) != 6 or not code.isdigit():
        return None
    if code.startswith('6'):
        return 'sh.' + code
    if code.startswith(('000', '001', '002', '003', '300', '301', '302')):
        return 'sz.' + code
    return None


def _number(value):
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _day(value):
    if not isinstance(value, str):
        return None
    return value[:10]


def events_between(start, end, *, fetch=_get):
    """Every ex-rights event with an ex-date inside ``[start, end]``.

    Paging is verified rather than trusted: the report's own ``count`` and
    ``pages`` must stay stable across pages, otherwise a page could slip through
    and the day would look empty when it was merely truncated.
    """
    clause = f"(EX_DIVIDEND_DATE>='{start}')(EX_DIVIDEND_DATE<='{end}')"
    events, skipped, seen = [], 0, set()
    page, pages, total = 1, None, None
    while pages is None or page <= pages:
        params = {'reportName': REPORT, 'columns': 'ALL', 'pageNumber': str(page),
                  'pageSize': str(PAGE_SIZE), 'sortColumns': 'EX_DIVIDEND_DATE',
                  'sortTypes': '-1', 'source': 'WEB', 'client': 'WEB', 'filter': clause}
        payload = fetch(ENDPOINT + '?' + urllib.parse.urlencode(params))
        result = payload.get('result')
        if payload.get('success') is not True or not isinstance(result, dict):
            raise ValueError('ex-rights report failed: ' + str(payload.get('message')))
        rows = result.get('data') or []
        if total is None:
            total, pages = int(result.get('count') or 0), int(result.get('pages') or 0)
            if total < 0 or pages < 0:
                raise ValueError('ex-rights report has no complete counts')
            if total and not rows:
                raise ValueError('ex-rights report returned no rows for a non-empty count')
        elif int(result.get('count') or 0) != total or int(result.get('pages') or 0) != pages:
            raise ValueError('ex-rights report changed while it was paged')
        for row in rows:
            code = market_code(row.get('SECURITY_CODE'))
            day = _day(row.get('EX_DIVIDEND_DATE'))
            if code is None or day is None:
                skipped += 1
                continue
            key = (code, day)
            if key in seen:
                continue
            seen.add(key)
            events.append({'code': code, 'ex_date': day,
                           'cash': _number(row.get('PRETAX_BONUS_RPS')),
                           'bonus': _number(row.get('BONUS_IT_RATIO')),
                           'transfer': _number(row.get('BONUS_RATIO')),
                           'report': _day(row.get('REPORT_DATE'))})
        page += 1
    events.sort(key=lambda item: (item['ex_date'], item['code']))
    return events, skipped, total


def build(start, end, sessions, *, fetch=_get, today=None):
    """The dated document: which sessions were checked, and what they contained.

    ``known_through`` is the newest session that was both inside the requested
    range and already in the past. A session in the future cannot be checked, so
    it does not advance the watermark.
    """
    sessions = sorted({str(day)[:10] for day in sessions if start <= str(day)[:10] <= end})
    if not sessions:
        raise ValueError('no trading session inside the requested ex-rights range')
    events, skipped, total = events_between(start, end, fetch=fetch)
    today = today or datetime.now(timezone.utc).date().isoformat()
    counts = {day: 0 for day in sessions}
    for item in events:
        if item['ex_date'] in counts:
            counts[item['ex_date']] += 1
    checked = [day for day in sessions if day <= today]
    if not checked:
        raise ValueError('every requested session is still in the future')
    return {'schema': 1, 'start': sessions[0], 'known_through': checked[-1],
            'days': {day: counts[day] for day in checked},
            'events': events, 'skipped': skipped, 'reported': total,
            'source': 'eastmoney:' + REPORT,
            'collected_at': datetime.now(timezone.utc).isoformat()}
