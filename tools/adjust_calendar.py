"""Fetch the market-wide ex-rights list and store it for the panel reader.

The per-security adjustment facts prove what happened up to the day each was
collected. Everything after that is unproven, and proving it one security at a
time is 5,500 requests for an answer that is "nothing happened" almost every
time. One dated list answers it for the whole market, which is exactly what
exchanges and data vendors publish daily.

DuckDB allows a single writer, so run this while the service is stopped:

    python tools/adjust_calendar.py --start 2026-11-28 --end 2026-12-02 --dry-run
    python tools/adjust_calendar.py --start 2026-11-28 --end 2026-12-02
"""
from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from collect.exrights import build
from market import DataBus, adjust_calendar, save_adjust_calendar
from storage import DataStore

DEFAULT_LOOKBACK = 10


def _sessions(bus, dataset, end: date) -> list[str]:
    value = bus.calendar(dataset)
    sessions = [str(day)[:10] for day in value.get('sessions') or ()]
    if not sessions:
        raise SystemExit('dataset calendar is empty: ' + dataset)
    return [day for day in sessions if day <= end.isoformat()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', default='.')
    parser.add_argument('--dataset', default='cn_a')
    parser.add_argument('--start', help='first ex-date to cover (default: 10 sessions back)')
    parser.add_argument('--end', help='last ex-date to cover (default: newest session held)')
    parser.add_argument('--dry-run', action='store_true')
    options = parser.parse_args()

    root = Path(options.project).resolve()
    bus = DataBus(DataStore(root))
    held = _sessions(bus, options.dataset, date.max)
    end = date.fromisoformat(options.end) if options.end else date.fromisoformat(held[-1])
    if options.start:
        start = date.fromisoformat(options.start)
    else:
        start = date.fromisoformat(held[max(0, len(held) - DEFAULT_LOOKBACK - 1)])
    if start > end:
        raise SystemExit(f'start {start} is after end {end}')

    document = build(start.isoformat(), end.isoformat(), held)
    print(f'除权名单 {start} → {end}：{len(document["events"])} 个事件，'
          f'{len(document["days"])} 个交易日已核对，水位 {document["known_through"]}')
    for day, count in sorted(document['days'].items()):
        marks = [item['code'] for item in document['events'] if item['ex_date'] == day]
        print(f'  {day} {count:>3} 个' + (('：' + ' '.join(marks[:6])) if marks else ''))
    if document['skipped']:
        print(f'  跳过 {document["skipped"]} 行（非沪深代码或缺除权日）')
    if options.dry_run:
        print('未写入（--dry-run）')
        return 0

    save_adjust_calendar(bus, options.dataset, document)
    stored = adjust_calendar(bus, options.dataset)
    print('已写入：水位', stored['known_through'], '事件', len(stored['events']))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
