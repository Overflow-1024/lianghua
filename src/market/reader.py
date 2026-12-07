"""Read standard source facts into aligned datasets."""
from __future__ import annotations

import duckdb
import json
import math
import numpy as np
import re
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from market import HistoryView, adjust_calendar, adjust_calendar_ref
from protocol import (
    Bar,
    DataError,
    Dataset,
    EXECUTION_FIELDS,
    HistoryBar,
    HistoryDay,
    LIQUIDITY_WINDOW,
    MarketFrame,
    RegistrationAction,
    _calendar_covers,
    _calendar_facts,
    normalize_security_id,
    validate_facts,
    Filter,
    SQLQuery,
    TableQuery,
)
from typing import Callable

def _digest(value):
    from market import digest
    return digest(value)
from zoneinfo import ZoneInfo

def _session_values(array, column):
    """One session of a value matrix as Python floats, absent values as ``None``.

    Indexing a matrix per symbol returns a numpy scalar, and testing it with
    ``np.isfinite`` pays a ufunc round trip for every cell. Summed over the
    cross-section that was tens of thousands of calls per session; one vector
    pass per field answers the same question with one call.
    """
    values = array[:, column]
    return [None if value != value else value
            for value in np.where(np.isfinite(values), values, np.nan).tolist()]


def _load_factor_cache(path: str, symbol: str, start: date,
                       end: date, read: Callable[[str], dict]) -> tuple[tuple[FactorEvent, ...], SourceHash]:
    from core.calculation import FactorEvent, SourceHash
    raw_file = read(path)
    payload = raw_file
    code = normalize_security_id(symbol)
    rows, _ = validate_facts(payload, kind="adjust", code=code,
                              start=start.isoformat(), end=end.isoformat(), year=None)
    events = []
    last_event = None
    for row in rows:
        effective = date.fromisoformat(row["date"])
        fore = float(row["forward"])
        back = float(row["backward"])
        events.append(FactorEvent(symbol, effective, fore, back))
        last_event = effective
    return tuple(events), SourceHash(str(path), _digest(raw_file))


def _load_stock_basic_anchor(path: str, symbol: str, first_bar: date,
                             read: Callable[[str], dict]) -> tuple[ListingAnchorEvidence, SourceHash]:
    from core.calculation import ListingAnchorEvidence, SourceHash
    """Use a normalized security fact as listing-anchor evidence."""
    file_bytes = read(path)
    payload = file_bytes
    code = normalize_security_id(symbol)
    rows, source_hash = validate_facts(
        payload, kind="security", code=code, start=None, end=None, year=None)
    row = rows[0]
    if row["type"] != "1":
        raise ValueError("security fact type or status is invalid")
    ipo_date = date.fromisoformat(row["listing_date"])
    out_date = None if row["delisting_date"] is None else date.fromisoformat(row["delisting_date"])
    if out_date is not None and out_date < first_bar:
        raise ValueError("security delisting predates first bar")
    if ipo_date != first_bar:
        raise ValueError(f"security listing {ipo_date} does not equal first raw bar {first_bar}")
    return (ListingAnchorEvidence(symbol, ipo_date, str(path), source_hash),
            SourceHash(str(path), _digest(file_bytes)))


def _load_factor_history(symbol: str, changes: tuple[dict, ...], read: Callable[[str], dict],
                         refs, conflicts):
    from core.calculation import FactorEvent
    """Use explicit alias intervals, checking unchanged basis at each seam.

    A rename is not a distribution. A numerical discontinuity requires further
    source evidence, never automatic rescaling or a stock-specific override.
    Prefix fore factors retain their provider basis; only back factors are
    used by this signal adapter.
    """
    incoming = {}
    for change in changes:
        if change['new_code'] in incoming:
            raise ValueError('ambiguous code-change history')
        incoming[change['new_code']] = change
    def load(code, visited):
        if code in visited:
            raise ValueError('cyclic code-change history')
        if normalize_security_id(code) in conflicts:
            raise ValueError('overlapping factor facts conflict: ' + code)
        item = refs.get(normalize_security_id(code))
        if item is None:
            raise DataError('missing', 'factor coverage not found: ' + code)
        path = item['reference']
        actual_start, actual_end = date.fromisoformat(item['start']), date.fromisoformat(item['end'])
        events, source = _load_factor_cache(path, code, actual_start, actual_end, read)
        if code not in incoming:
            return events, (source,)
        change = incoming[code]
        if not change['factor_basis_continuity_verified']:
            raise ValueError('unverified code-change history')
        before, hashes = load(change['old_code'], visited | {code})
        cut = change['effective_date']
        prefix = tuple(event for event in before if event.effective_date < cut)
        suffix = tuple(event for event in events if event.effective_date >= cut)
        if not prefix or not suffix or suffix[0].effective_date != cut:
            raise ValueError('missing factor seam evidence')
        if not math.isclose(prefix[-1].back_factor, suffix[0].back_factor,
                            rel_tol=1e-8, abs_tol=1e-8):
            raise ValueError('contradictory rename factor basis')
        renamed = tuple(FactorEvent(code, event.effective_date, event.fore_factor,
                                    event.back_factor) for event in prefix)
        return (renamed + suffix,
                hashes + (source,))
    return load(symbol, set())


def _load_code_changes(path: str, read: Callable[[str], dict]) -> tuple[tuple[dict, ...], SourceHash]:
    from core.calculation import SourceHash
    file_bytes = read(path)
    payload = file_bytes
    if not isinstance(payload, dict) or payload.get("schema") != 1 or not isinstance(payload.get("events"), list):
        raise ValueError("unsupported code-change evidence schema")
    changes = []
    outgoing = {}
    incoming = set()
    for item in payload["events"]:
        if not isinstance(item, dict):
            raise ValueError("malformed code-change event")
        if not re.fullmatch(r"\d{6}", str(item.get("old_code", ""))) or not re.fullmatch(
            r"\d{6}", str(item.get("new_code", ""))
        ):
            raise ValueError("invalid old or new code in code-change evidence")
        try:
            effective_date = date.fromisoformat(item["effective_date"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("invalid code-change effective date") from exc
        verified = item.get("factor_basis_continuity_verified")
        if not isinstance(verified, bool):
            raise ValueError("code-change factor-basis verdict is missing")
        old_code, new_code = item["old_code"], item["new_code"]
        if old_code == new_code or old_code in outgoing or new_code in incoming:
            raise ValueError("ambiguous code-change graph")
        change = {"old_code": old_code, "new_code": new_code,
                  "effective_date": effective_date,
                  "factor_basis_continuity_verified": verified}
        outgoing[old_code] = change
        incoming.add(new_code)
        changes.append(change)
    for start in outgoing:
        code, previous_date, visited = start, None, set()
        while code in outgoing:
            if code in visited:
                raise ValueError("cyclic code-change graph")
            visited.add(code)
            change = outgoing[code]
            if previous_date is not None and change["effective_date"] <= previous_date:
                raise ValueError("reverse code-change dates")
            previous_date = change["effective_date"]
            code = change["new_code"]
    return tuple(changes), SourceHash(str(path), _digest(file_bytes))


def _float_or_nan(value: object, field: str, code: str, day: str,
                  *, positive: bool) -> float:
    if value is None:
        return math.nan
    if isinstance(value, bool):
        raise ValueError(f"{code} {day}: invalid {field}: {value!r}")
    number = float(value)
    if not math.isfinite(number) or (positive and number <= 0) or (not positive and number < 0):
        raise ValueError(f"{code} {day}: invalid {field}: {value!r}")
    return number


class _BarEvidenceError(ValueError):
    def __init__(self, reason: str, detail: str):
        self.reason = reason
        super().__init__(detail)


def _outside_coverage(span, day) -> bool:
    """True when the session predates listing or postdates delisting.

    A series has no row at all outside its own covered span; that absence is
    the instrument's life, not an unknown trading state. Gaps *inside* the
    span stay defects.
    """
    if span is None:
        return True
    text = day.isoformat()
    return text < span[0] or text > span[1]


def _level_series_codes(data) -> frozenset[str]:
    """Codes registered as benchmarks quote a level, not a tradable price.

    An index row carries the turnover of the whole market it summarises, so
    ``amount / volume`` is a per-share average price and never the quoted
    level. Benchmark series therefore opt out of the turnover/price-band test
    while keeping every other bar check.
    """
    try:
        registry = data.registry()
    except Exception:  # noqa: BLE001 - registry absence must not break bar reads
        return frozenset()
    if not isinstance(registry, Mapping):
        return frozenset()
    codes = set()
    for item in registry.get('benchmarks') or ():
        if not isinstance(item, Mapping):
            continue
        code = item.get('code')
        if not isinstance(code, str) or not code:
            continue
        try:
            codes.add(normalize_security_id(code))
        except ValueError:
            continue
    return frozenset(codes)


def _is_level_series(code: str, level_codes: frozenset[str]) -> bool:
    if not level_codes:
        return False
    try:
        return normalize_security_id(code) in level_codes
    except ValueError:
        return False


def _traded_bar(status: object, prices: tuple[float, float, float, float],
                volume: float, amount: float, *, level_series: bool = False) -> bool:
    """One source-status/turnover predicate for all codes and dates.

    A suspended row may carry yesterday's positive close for valuation; it is
    not an observation for MA or returns. An unknown status with no turnover
    is not silently classified as either a trade or a suspension.

    ``level_series`` marks an index or rate series whose quoted value is a
    level rather than a share price; its turnover columns aggregate the
    underlying market and cannot be reconciled against the quoted range.
    """
    if status is not None:
        if isinstance(status, bool) or status not in (0, 0.0, 1, 1.0):
            raise _BarEvidenceError("invalid_trade_status", f"status={status!r}")
        if status == 0:
            if (math.isfinite(volume) and volume > 0) or (math.isfinite(amount) and amount > 0):
                raise _BarEvidenceError("contradictory_trade_state",
                                        f"status=0, volume={volume}, amount={amount}")
            return False
    if math.isfinite(volume) and volume > 0 and math.isfinite(amount) and amount > 0:
        if not all(math.isfinite(value) and value > 0 for value in prices):
            raise _BarEvidenceError("invalid_source_price", f"traded OHLC={prices}")
        # RMB turnover / shares must lie inside the raw daily trading range.
        # A 1% tolerance absorbs source rounding, not a change of price basis.
        if not level_series:
            vwap = amount / volume
            if not prices[2] * 0.99 <= vwap <= prices[1] * 1.01:
                raise _BarEvidenceError("inconsistent_price_basis",
                                        f"VWAP={vwap}, low={prices[2]}, high={prices[1]}")
        return True
    if status == 1:
        raise _BarEvidenceError("contradictory_trade_state",
                                f"status=1, volume={volume}, amount={amount}")
    if ((not math.isfinite(volume) or volume == 0)
            and (not math.isfinite(amount) or amount == 0)):
        raise _BarEvidenceError("unknown_trade_state",
                                f"status missing, volume={volume}, amount={amount}, OHLC={prices}")
    raise _BarEvidenceError("contradictory_trade_state",
                            f"status missing, volume={volume}, amount={amount}")


def _load_adjusted_panel(data, dataset, *, factor_start, factor_end, code_changes_path,
                         stock_basic_dir=True, symbols=None, date_start=None, date_end=None,
                         factor_template, stock_basic_template, read, as_of=None):
    from core.calculation import (AdjustedPricePanel, AdjustmentCoverageError, CoverageIssue,
                                  SourceHash)
    """Load the *entire* supplied A-share source with fail-closed factor coverage.

    A first bar preceding the first adjustment requires a verified listing date
    equal to that bar and no unresolved security code change. Listing identity
    and adjustment coverage come from standard fact records.
    """
    if not isinstance(factor_start, date) or not isinstance(factor_end, date) or factor_start > factor_end:
        raise ValueError('valid factor_start and factor_end dates are required')
    daily_dir = data.manifest(dataset)['inputs']['bars']
    filters = []
    definition = data.definition(daily_dir[5:])
    def day_value(value):
        return value if definition.columns['date'] == 'DATE' else value.isoformat()
    if date_start is not None: filters.append(Filter('date', 'ge', day_value(date_start)))
    if date_end is not None: filters.append(Filter('date', 'le', day_value(date_end)))
    if symbols is not None:
        aliases = sorted({alias for symbol in symbols for alias in (normalize_security_id(symbol), normalize_security_id(symbol).split('.')[-1])})
        filters.append(Filter('code', 'in', aliases))
    selected = data.table(daily_dir, filters=filters)
    if selected.num_rows == 0:
        raise AdjustmentCoverageError((CoverageIssue('*', 'missing_source', daily_dir),))
    source_hashes = (SourceHash(daily_dir, _digest(selected)),)
    needed_cols = ("code", "date", "open", "high", "low", "close", "volume", "amount", "tradestatus", "name")
    if all(col in selected.schema.names for col in needed_cols):
        selected = selected.select(list(needed_cols))
    connection = duckdb.connect()
    connection.register('raw_bars', selected)
    del selected
    try:
        changes, identity_hash = _load_code_changes(code_changes_path, read)
    except (OSError, ValueError, TypeError) as exc:
        connection.close()
        raise AdjustmentCoverageError((CoverageIssue('*', 'invalid_code_change_evidence', str(exc)),)) from exc
    source = ("(SELECT split_part(identity, '.', 2) AS code, * EXCLUDE(code, identity) "
              "FROM (SELECT *, CASE WHEN contains(code, '.') THEN lower(code) "
              "WHEN starts_with(code, '6') THEN 'sh.' || code ELSE 'sz.' || code END AS identity "
              "FROM raw_bars)")
    query_params = []
    if symbols is not None:
        source += " WHERE identity IN (SELECT * FROM UNNEST(?))"
        query_params.append([normalize_security_id(symbol) for symbol in symbols])
    source += ")"
    try:
        bounds = connection.execute(
            "SELECT code, min(date), max(date), count(*), count(DISTINCT date), "
            "arg_max(name, date) FROM " + source + " GROUP BY code ORDER BY code",
            query_params,
        ).fetchall()
        calendar_strings = [row[0] for row in connection.execute(
            "SELECT DISTINCT date FROM " + source + " ORDER BY date", query_params
        ).fetchall()]
        if not bounds or not calendar_strings:
            raise AdjustmentCoverageError((CoverageIssue("*", "empty_source", str(daily_dir)),))
        issues: list[CoverageIssue] = []
        symbols: list[str] = []
        names: list[str] = []
        factor_events: list[FactorEvent] = []
        listing_anchors: list[ListingAnchorEvidence] = []
        cache_hashes: list[SourceHash] = []
        stock_basic_hashes: list[SourceHash] = []
        events_by_code: dict[str, tuple[FactorEvent, ...]] = {}
        listing_anchor_codes: set[str] = set()
        # One batched evidence read replaces a query per symbol per fact kind.
        candidates = {normalize_security_id(str(row[0])) for row in bounds}
        candidates.update(normalize_security_id(change['old_code']) for change in changes)
        candidates.update(normalize_security_id(change['new_code']) for change in changes)
        windows = {}
        incoming = {normalize_security_id(change['new_code']):
                    (normalize_security_id(change['old_code']), change['effective_date'])
                    for change in changes}
        for row in bounds:
            code = normalize_security_id(str(row[0]))
            first, last = date.fromisoformat(str(row[1])), date.fromisoformat(str(row[2]))
            seen = set()
            while code not in seen:
                seen.add(code)
                if code in incoming:
                    old, cut = incoming[code]
                    current_first = cut
                    last = max(last, cut)
                else:
                    current_first = first
                previous = windows.get(code)
                windows[code] = (min(current_first, previous[0]), max(last, previous[1])) if previous else (current_first, last)
                if code not in incoming:
                    break
                last = cut - timedelta(days=1)
                first = min(first, last)
                code = old
        # A fact that stops before the window is still usable evidence: the
        # market-wide ex-rights list can bridge the remainder. Only the *start*
        # bound is safe to apply here; the end is decided per code below.
        filters = [Filter('kind', 'eq', 'adjust'), Filter('code', 'in', sorted(windows)),
                   Filter('start', 'le', max(end for _, end in windows.values()).isoformat())]
        # The requested end bounds the fact's covered range, not its publication
        # time. The fact schema does not establish when a revision became known.
        if as_of is not None:
            filters.append(Filter('end', 'le', as_of.isoformat()))
        coverage = data.scan(TableQuery('fact_coverage', tuple(filters))).table.to_pylist()
        refs, eligible, overlapping = {}, {}, {}
        current_codes = {normalize_security_id(str(row[0])) for row in bounds}
        if as_of is not None:
            current_codes -= {normalize_security_id(change['old_code']) for change in changes
                              if change['effective_date'] <= as_of}
        # A per-code adjustment fact stops at the day it was collected. The rest
        # of the window is proven by the market-wide ex-rights list instead: a
        # dated, checked statement that no security had an event. Absence of
        # that list is never evidence of absence. ``as_of`` keeps its stricter
        # rule because a snapshot collected later cannot prove an earlier view.
        calendar_doc = adjust_calendar(data, dataset) if as_of is None else None
        if calendar_doc is not None:
            source_hashes += (SourceHash(adjust_calendar_ref(dataset), _digest(calendar_doc)),)
        checked_days = set(calendar_doc['days']) if calendar_doc else set()
        watermark = date.fromisoformat(calendar_doc['known_through']) if calendar_doc else None
        events_by_code = {}
        if calendar_doc:
            for event in calendar_doc['events']:
                events_by_code.setdefault(normalize_security_id(event['code']), set()).add(
                    date.fromisoformat(event['ex_date']))
        aliases = {}
        for code in windows:
            chain, seen, cursor = {code}, set(), code
            while cursor in incoming and cursor not in seen:
                seen.add(cursor)
                cursor = normalize_security_id(incoming[cursor][0])
                chain.add(cursor)
            aliases[code] = chain
        cal_iso = [str(day) for day in calendar_strings]
        unchecked_prefix = [0]
        for day in cal_iso:
            unchecked_prefix.append(unchecked_prefix[-1] + (0 if day in checked_days else 1))
        def calendar_covers(code, end, last):
            if watermark is None or watermark < last:
                return False
            lo = bisect_right(cal_iso, end.isoformat())
            hi = bisect_right(cal_iso, last.isoformat())
            if unchecked_prefix[hi] > unchecked_prefix[lo]:
                return False
            return not any(any(end < day <= last for day in events_by_code.get(alias, ()))
                           for alias in aliases.get(code, (code,)))
        for item in coverage:
            window = windows.get(item['code'])

            if (window is None or not item.get('start') or not item.get('end') or
                    date.fromisoformat(item['start']) > window[1] or
                    (date.fromisoformat(item['end']) < window[0] and
                     not calendar_covers(item['code'], date.fromisoformat(item['end']), window[1])) or
                    (as_of is not None and item['end'] > as_of.isoformat())):
                continue
            overlapping.setdefault(item['code'], []).append(item)
            end = date.fromisoformat(item['end'])
            proven = end >= window[1] or calendar_covers(item['code'], end, window[1])
            if (date.fromisoformat(item['start']) <= window[0] and proven
                    and (as_of is None or item['code'] not in current_codes or item['end'] == as_of.isoformat())):
                eligible.setdefault(item['code'], []).append(item)
        for code, items in eligible.items():
            refs[code] = max(items, key=lambda item: (item['end'], item['start']))
        evidence_names = {item['reference'] for code, items in overlapping.items() if code in refs for item in items}
        if stock_basic_dir is not None:
            evidence_names.update(stock_basic_template.format(symbol=code, provider_code=code)
                                  for code in candidates)
        prefetched = data.facts(sorted(evidence_names))
        conflicts = set()
        for security, items in overlapping.items():
            if len(items) < 2 or security not in refs:
                continue
            first, last = windows[security]
            histories = {}
            for item in items:
                try:
                    events, _ = _load_factor_cache(item['reference'], security,
                        date.fromisoformat(item['start']), date.fromisoformat(item['end']),
                        lambda path: prefetched[path])
                except (KeyError, OSError, ValueError, TypeError):
                    conflicts.add(security)
                    break
                histories[item['reference']] = events
            selected = refs[security]
            if selected['reference'] not in histories:
                continue
            a = histories[selected['reference']]
            a_days = [event.effective_date for event in a]
            for item in items:
                if item['reference'] == selected['reference'] or item['reference'] not in histories:
                    continue
                b = histories[item['reference']]
                begin = max(first, date.fromisoformat(selected['start']), date.fromisoformat(item['start']))
                finish = min(last, date.fromisoformat(selected['end']), date.fromisoformat(item['end']))
                b_days = [event.effective_date for event in b]
                for day in sorted(set(a_days) | set(b_days) | {begin}):
                    if day < begin or day > finish:
                        continue
                    i, j = bisect_right(a_days, day) - 1, bisect_right(b_days, day) - 1
                    if i >= 0 and j >= 0 and not math.isclose(a[i].back_factor, b[j].back_factor, rel_tol=1e-10):
                        conflicts.add(security)
                        break
        def evidence_read(path):
            if path in prefetched:
                return prefetched[path]
            return read(path)
        for code, first_string, last_string, count, distinct_count, name in bounds:
            code = str(code)
            symbols.append(code)
            names.append(str(name))
            if count != distinct_count:
                issues.append(CoverageIssue(code, "duplicate_source_bar",
                                            f"{count - distinct_count} duplicate code-date rows"))
            try:
                market_code = normalize_security_id(code)
                first = date.fromisoformat(str(first_string))
                last = date.fromisoformat(str(last_string))
            except (TypeError, ValueError) as exc:
                issues.append(CoverageIssue(code, "invalid_source_identity_or_date", str(exc)))
                continue
            if market_code in conflicts:
                issues.append(CoverageIssue(code, 'invalid_factor_history', 'overlapping factor facts conflict'))
                continue
            unresolved = [change for change in changes
                          if not change["factor_basis_continuity_verified"]
                          and ((change["new_code"] == code and first < change["effective_date"])
                               or (change["old_code"] == code and last >= change["effective_date"]))]
            if unresolved:
                change = unresolved[0]
                issues.append(CoverageIssue(
                    code, "unverified_code_change",
                    f"{change['old_code']}->{change['new_code']} on {change['effective_date']}"))
                continue
            cache_path = factor_template.format(
                symbol=normalize_security_id(code), start=factor_start, end=factor_end)
            try:
                events, history_hashes = _load_factor_history(code, changes, evidence_read,
                                                              refs=refs, conflicts=conflicts)
            except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
                reason = "missing_factor_cache" if isinstance(exc, DataError) and exc.code == 'missing' else "invalid_factor_history"
                issues.append(CoverageIssue(code, reason, f"{cache_path}: {exc}"))
                continue
            cache_hashes.extend(history_hashes)
            if not events:
                issues.append(CoverageIssue(code, "missing_initial_anchor",
                                            f"first raw bar {first}, no factor events"))
                continue
            if events[0].effective_date > first:
                if stock_basic_dir is None:
                    issues.append(CoverageIssue(
                        code, "missing_initial_anchor",
                        "per-code stock-basic and code-change evidence are required"))
                    continue
                stock_basic_path = stock_basic_template.format(
                    symbol=normalize_security_id(code), provider_code=market_code)
                try:
                    anchor, source_hash = _load_stock_basic_anchor(stock_basic_path, code, first, evidence_read)
                except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
                    reason = ("missing_stock_basic_snapshot" if isinstance(exc, DataError) and exc.code == 'missing'
                              else "missing_initial_anchor" if "does not equal first raw bar" in str(exc)
                              else "invalid_stock_basic_snapshot")
                    issues.append(CoverageIssue(code, reason, f"{stock_basic_path}: {exc}"))
                    continue
                listing_anchors.append(anchor)
                stock_basic_hashes.append(source_hash)
                listing_anchor_codes.add(code)
            events_by_code[code] = events
            factor_events.extend(events)
        calendar = None
        try:
            calendar = tuple(date.fromisoformat(str(value)) for value in calendar_strings)
        except (TypeError, ValueError) as exc:
            issues.append(CoverageIssue('*', 'invalid_source_date', str(exc)))
        symbol_tuple = tuple(symbols)
        arrays = None
        traded_bar = None
        # Failed factor/identity evidence still needs independent bar auditing,
        # but cannot produce a panel. Do not allocate its dense price matrices.
        if not issues:
            shape = (len(symbol_tuple), len(calendar))
            arrays = {field: np.full(shape, np.nan, dtype=np.float64)
                      for field in ("open", "high", "low", "close", "volume", "amount")}
            traded_bar = np.zeros(shape, dtype=bool)
        bar_issue_counts: dict[tuple[str, str], int] = {}
        bar_issue_examples: dict[tuple[str, str], tuple[str, str]] = {}
        checked_bars = 0
        level_codes = _level_series_codes(data)
        code_index = {code: row for row, code in enumerate(symbol_tuple)}
        date_index = {str(day): column for column, day in enumerate(calendar_strings)}
        is_level_by_row = np.fromiter(
            (_is_level_series(code, level_codes) for code in symbol_tuple),
            dtype=bool, count=len(symbol_tuple),
        )
        import pyarrow as pa
        import pyarrow.compute as pc
        sym_pa = pa.array(symbol_tuple, type=pa.string())
        date_pa = pa.array([str(day) for day in calendar_strings], type=pa.string())
        def _numeric_arrow(dtype):
            return (pa.types.is_floating(dtype) or pa.types.is_integer(dtype)
                    or pa.types.is_decimal(dtype) or pa.types.is_null(dtype))
        def _record_row_python(code, day, raw_open, raw_high, raw_low, raw_close, volume, amount, status):
            code_s, day_s = str(code), str(day)
            try:
                numbers = {field: _float_or_nan(value, field, code_s, day_s, positive=False)
                           for field, value in (
                    ("open", raw_open), ("high", raw_high),
                    ("low", raw_low), ("close", raw_close),
                    ("volume", volume), ("amount", amount),
                )}
                prices = tuple(numbers[field] for field in ("open", "high", "low", "close"))
                traded = _traded_bar(status, prices, numbers['volume'], numbers['amount'],
                                     level_series=_is_level_series(code_s, level_codes))
                if arrays is not None:
                    row, column = code_index[code_s], date_index[day_s]
                    for field, number in numbers.items(): arrays[field][row, column] = number
                    traded_bar[row, column] = traded
            except _BarEvidenceError as exc:
                reason, detail = exc.reason, str(exc)
            except (TypeError, ValueError, OverflowError) as exc:
                reason, detail = "invalid_source_price", str(exc)
            else:
                return
            key = (code_s, reason)
            bar_issue_counts[key] = bar_issue_counts.get(key, 0) + 1
            prev = bar_issue_examples.get(key)
            if prev is None or day_s < prev[0]:
                bar_issue_examples[key] = (day_s, f"{day_s}: {detail}")
        reader = connection.execute(
            "SELECT code, date, open, high, low, close, volume, amount, tradestatus "
            "FROM " + source, query_params,
        ).to_arrow_reader(batch_size=200_000)
        for batch in reader:
            n_rows = batch.num_rows
            if n_rows == 0:
                continue
            checked_bars += n_rows
            schema = batch.schema
            fast_ok = all(_numeric_arrow(schema.field(f).type)
                          for f in ("open", "high", "low", "close", "volume", "amount", "tradestatus"))
            if not fast_ok:
                columns = batch.to_pydict()
                for values in zip(*(columns[field] for field in
                                    ("code", "date", "open", "high", "low", "close", "volume", "amount", "tradestatus")),
                                  strict=True):
                    _record_row_python(*values)
                continue
            def _to_f64_and_null(col):
                if pa.types.is_null(col.type):
                    return np.full(n_rows, np.nan, dtype=np.float64), np.ones(n_rows, dtype=bool)
                null_mask = col.is_null().to_numpy(zero_copy_only=False)
                f64 = col if pa.types.is_float64(col.type) else pc.cast(col, pa.float64())
                arr = f64.to_numpy(zero_copy_only=False)
                if null_mask.any():
                    arr = np.where(null_mask, np.nan, arr)
                return arr, null_mask
            o_arr, o_null = _to_f64_and_null(batch.column("open"))
            h_arr, h_null = _to_f64_and_null(batch.column("high"))
            l_arr, l_null = _to_f64_and_null(batch.column("low"))
            c_arr, c_null = _to_f64_and_null(batch.column("close"))
            v_arr, v_null = _to_f64_and_null(batch.column("volume"))
            a_arr, a_null = _to_f64_and_null(batch.column("amount"))
            st_arr, st_null = _to_f64_and_null(batch.column("tradestatus"))
            bad_num = (
                ((~o_null) & (~np.isfinite(o_arr) | (o_arr < 0.0)))
                | ((~h_null) & (~np.isfinite(h_arr) | (h_arr < 0.0)))
                | ((~l_null) & (~np.isfinite(l_arr) | (l_arr < 0.0)))
                | ((~c_null) & (~np.isfinite(c_arr) | (c_arr < 0.0)))
                | ((~v_null) & (~np.isfinite(v_arr) | (v_arr < 0.0)))
                | ((~a_null) & (~np.isfinite(a_arr) | (a_arr < 0.0)))
            )
            code_col = batch.column("code")
            if not pa.types.is_string(code_col.type):
                code_col = pc.cast(code_col, pa.string())
            row_idx_pa = pc.index_in(code_col, value_set=sym_pa)
            row_idx_valid = ~row_idx_pa.is_null().to_numpy(zero_copy_only=False)
            row_idx = row_idx_pa.fill_null(0).to_numpy(zero_copy_only=False)
            row_is_level = (is_level_by_row[row_idx] & row_idx_valid) if level_codes else False
            st_bad = (~st_null) & (~((st_arr == 0.0) | (st_arr == 1.0)))
            st_zero = (~st_null) & (st_arr == 0.0)
            v_pos = np.isfinite(v_arr) & (v_arr > 0.0)
            a_pos = np.isfinite(a_arr) & (a_arr > 0.0)
            has_turnover = (~st_zero) & (~st_bad) & v_pos & a_pos
            ohlc_pos = (np.isfinite(o_arr) & (o_arr > 0.0) & np.isfinite(h_arr) & (h_arr > 0.0)
                        & np.isfinite(l_arr) & (l_arr > 0.0) & np.isfinite(c_arr) & (c_arr > 0.0))
            vwap = np.divide(a_arr, v_arr, out=np.zeros(n_rows, dtype=np.float64), where=has_turnover)
            vwap_ok = (l_arr * 0.99 <= vwap) & (vwap <= h_arr * 1.01)
            if isinstance(row_is_level, np.ndarray):
                vwap_ok = vwap_ok | row_is_level
            valid_row = (~bad_num) & (~st_bad) & (
                (st_zero & (~v_pos) & (~a_pos))
                | (has_turnover & ohlc_pos & vwap_ok)
            )
            if arrays is not None:
                date_col = batch.column("date")
                if not pa.types.is_string(date_col.type):
                    date_col = pc.cast(date_col, pa.string())
                col_idx = pc.index_in(date_col, value_set=date_pa).to_numpy(zero_copy_only=False)
                if valid_row.all():
                    arrays["open"][row_idx, col_idx] = o_arr
                    arrays["high"][row_idx, col_idx] = h_arr
                    arrays["low"][row_idx, col_idx] = l_arr
                    arrays["close"][row_idx, col_idx] = c_arr
                    arrays["volume"][row_idx, col_idx] = v_arr
                    arrays["amount"][row_idx, col_idx] = a_arr
                    traded_bar[row_idx, col_idx] = has_turnover
                else:
                    ri, ci = row_idx[valid_row], col_idx[valid_row]
                    arrays["open"][ri, ci] = o_arr[valid_row]
                    arrays["high"][ri, ci] = h_arr[valid_row]
                    arrays["low"][ri, ci] = l_arr[valid_row]
                    arrays["close"][ri, ci] = c_arr[valid_row]
                    arrays["volume"][ri, ci] = v_arr[valid_row]
                    arrays["amount"][ri, ci] = a_arr[valid_row]
                    traded_bar[ri, ci] = has_turnover[valid_row]
            if not valid_row.all():
                bad_pos = np.flatnonzero(~valid_row)
                bad_batch = batch.take(pa.array(bad_pos))
                columns = bad_batch.to_pydict()
                for values in zip(*(columns[field] for field in
                                    ("code", "date", "open", "high", "low", "close", "volume", "amount", "tradestatus")),
                                  strict=True):
                    _record_row_python(*values)
        if bar_issue_counts:
            issues.extend(
                CoverageIssue(code, reason,
                              f"{count} row(s); example {bar_issue_examples[(code, reason)][1]}")
                for (code, reason), count in sorted(bar_issue_counts.items())
            )
        if issues:
            raise AdjustmentCoverageError(tuple(issues), checked_bars=checked_bars)

        factor = np.full(shape, np.nan, dtype=np.float64)
        ordinal_calendar = np.asarray([day.toordinal() for day in calendar], dtype=np.int64)
        for row, code in enumerate(symbol_tuple):
            events = events_by_code[code]
            dates = np.asarray([event.effective_date.toordinal() for event in events], dtype=np.int64)
            values = np.asarray([event.back_factor for event in events], dtype=np.float64)
            positions = np.searchsorted(dates, ordinal_calendar, side="right") - 1
            valid = (positions >= 0) & np.isfinite(arrays["close"][row])
            factor[row, valid] = values[positions[valid]]
            if code in listing_anchor_codes:
                before_first_event = (positions < 0) & np.isfinite(arrays["close"][row])
                factor[row, before_first_event] = 1.0
        priced = np.isfinite(arrays["close"])
        unanchored = priced & ~np.isfinite(factor)
        if unanchored.any():
            row, column = np.argwhere(unanchored)[0]
            raise AdjustmentCoverageError((CoverageIssue(
                symbol_tuple[row], "missing_bar_factor", str(calendar[column])),))
        return AdjustedPricePanel(
            calendar=calendar, symbols=symbol_tuple, names=tuple(names),
            raw_open=arrays["open"], raw_high=arrays["high"],
            raw_low=arrays["low"], raw_close=arrays["close"],
            volume=arrays["volume"], amount=arrays["amount"],
            back_factor=factor, traded_bar=traded_bar,
            signal_close=np.where(traded_bar, arrays["close"] * factor, np.nan),
            factor_events=tuple(factor_events),
            listing_anchors=tuple(listing_anchors),
            source_hashes=source_hashes + tuple(cache_hashes) + tuple(stock_basic_hashes)
            + (identity_hash,),
        )
    finally:
        connection.close()


def _delisting_evidence(data, symbols):
    """Declared delisting dates for the queried identities, keyed by both spellings.

    The fact is a post-hoc, recorded event (``delisting_date`` from the exchange
    listing/delisting catalogue).  Settlement uses it only as a terminal state;
    it is deliberately not offered to strategies, where it would be a look-ahead.
    """
    from protocol import normalize_security_id

    declared = {}
    for symbol in symbols:
        try:
            declared.setdefault(normalize_security_id(symbol), []).append(symbol)
        except ValueError:
            continue
    if not declared:
        return {}
    try:
        rows = data.scan(TableQuery('fact_security')).table.to_pylist()
    except DataError as error:
        # A dataset without a security catalogue has no delisting evidence; every
        # identity is simply treated as still listed.
        if error.code == 'missing_table':
            return {}
        raise
    delistings = {}
    for row in rows:
        reference = row.get('reference')
        if not isinstance(reference, str) or not reference.startswith('fact:security:'):
            continue
        value = row.get('delisting_date')
        if not value:
            continue
        try:
            identity = normalize_security_id(reference[len('fact:security:'):].split(':', 1)[0])
        except ValueError:
            continue
        for symbol in declared.get(identity, ()):
            delistings[symbol] = str(value)
        if identity in declared:
            delistings[identity] = str(value)
    return delistings


def _load_dataset(data, query):
    from core.calculation import (normalize_dividend_records, reconcile_corporate_actions,
                                  TaxLedger, FeePolicy, TaxPolicy)
    from strategy import canonical_hash
    provided={'open','high','low','close','volume','amount','signal_close'}
    if query.frequency!='daily' or query.price_basis!='adjusted':
        raise ValueError('historical adapter supports daily adjusted signal data only')
    dataset_id=query.dataset
    read = data.object
    def source_ref(name):
        return name, None, None
    def related_name(base, child):
        return child
    manifest=data.manifest(dataset_id)
    overlap=set(manifest.get('fields',{}))&provided
    if overlap: raise ValueError('reserved price fields cannot be redefined: '+', '.join(sorted(overlap)))
    scope=manifest['scope']
    if not isinstance(scope['universe'],str) or not scope['universe'].strip(): raise ValueError('explicit dataset universe scope required')
    if query.universe!='dataset' and query.universe!=scope['universe']:
        raise ValueError(f'universe_scope_mismatch: 策略要求 {query.universe}；数据仅为 {scope["universe"]}，不能替代全市场。')
    extra={name:manifest['fields'][name] for name in set(query.fields)-provided
           if name in manifest.get('fields',{})}
    missing=set(query.fields)-provided-set(extra)
    if missing: raise ValueError('unsupported_fields: '+', '.join(sorted(missing)))
    daily_extra={name:spec for name,spec in extra.items()
                 if isinstance(spec,dict) and set(spec)=={'column','unit'}}
    facts_extra={name:spec for name,spec in extra.items()
                 if isinstance(spec,dict) and set(spec)=={'source','file','code','effective','known','column','unit'}
                 and spec.get('source')=='facts'}
    if set(daily_extra)|set(facts_extra)!=set(extra):
        raise ValueError('declared numeric field binding is invalid')
    for name,spec in extra.items():
        if any(not isinstance(value,str) or not value.strip() for value in spec.values()):
            raise ValueError('declared numeric field column and unit required: '+name)

    refs=manifest['files']
    if not isinstance(refs,list) or not refs: raise ValueError('historical evidence files are required')
    bound_names=set()
    hashes={}
    market_files={}
    account_files={}
    for ref in refs:
        if not isinstance(ref, dict) or not isinstance(ref.get('file'), str):
            raise ValueError('historical evidence file reference is malformed')
        if ref['file'] in bound_names:
            raise ValueError('duplicate historical evidence file')
        bound_names.add(ref['file'])
    for name,spec in facts_extra.items():
        if spec['file'] not in bound_names or not spec['file'].startswith('lake:'):
            raise ValueError(f'declared fact table must be bound as evidence: {name}')
    prefetched_facts={}
    def evidence(name):
        path, _, _ = source_ref(name)
        if str(path) not in hashes:
            hashes[str(path)]=_digest(prefetched_facts[name]) if name in prefetched_facts else data.evidence(name)
        account_files[str(path)]=hashes[str(path)]
        return path
    def market_evidence(name):
        path=evidence(name)
        market_files[str(path)]=hashes[str(path)]
        return path
    inputs=manifest.get('inputs')
    if not isinstance(inputs,dict) or not isinstance(inputs.get('calendar'),str):
        raise ValueError('calendar input must name a calendar file')
    calendar_name=inputs['calendar']
    market_evidence(calendar_name)
    calendar_payload=read(calendar_name)
    calendar, coverage = _calendar_facts(calendar_payload)
    calendar_start=coverage[0][0]
    calendar_end=coverage[-1][1]
    bars_dir=inputs['bars']
    adjustments=inputs['adjustments']
    securities=inputs['securities']
    stock_dir='fact:security:'
    changes_name=inputs['code_changes']
    policy_name=inputs['account_policy']
    factor_start=date.fromisoformat(adjustments['start'])
    factor_end=date.fromisoformat(adjustments['end'])
    declared=tuple(scope.get('symbols', ()))
    declared_ids=tuple(normalize_security_id(symbol) for symbol in declared)
    if len(set(declared_ids)) != len(declared_ids):
        raise ValueError('declared security scope contains duplicate identities')
    requested_ids=None if query.symbols is None else tuple(
        normalize_security_id(symbol) for symbol in query.symbols)
    if requested_ids is not None and len(set(requested_ids)) != len(requested_ids):
        raise ValueError('requested symbols contain duplicate identities')
    if requested_ids is not None and declared_ids and not set(requested_ids) <= set(declared_ids):
        raise ValueError('requested symbols are outside supplied dataset')
    if query.universe!='dataset' and scope['universe']!=query.universe:
        raise ValueError('universe_scope_mismatch: dataset scope does not satisfy the requested universe')
    if query.start < calendar[0] or query.end > calendar[-2]:
        raise ValueError('requested interval is outside historical snapshot')
    if query.universe!='dataset' and requested_ids is not None and set(requested_ids)!=set(declared_ids):
        raise ValueError('universe_scope_mismatch: requested subset does not satisfy complete universe')
    from bisect import bisect_left, bisect_right
    start_index=bisect_left(calendar,query.start)
    end_index=bisect_right(calendar,query.end)-1
    if start_index >= len(calendar)-1 or end_index < start_index:
        raise ValueError('requested interval contains no trading sessions')
    warmup=max(query.history,LIQUIDITY_WINDOW)
    if start_index < warmup:
        raise ValueError(f'insufficient pre-start history: requires {warmup} sessions (strategy and execution)')
    read_start=calendar[start_index-warmup]
    actual_start=calendar[start_index]
    actual_end=calendar[end_index]
    plugins=manifest.get('signal_plugins',{})
    if not isinstance(plugins,dict):
        raise ValueError('signal_plugins must be a mapping')
    scaler=plugins.get('scaler')
    if scaler is not None and isinstance(scaler,dict) and isinstance(scaler.get('fit_start'),str):
        fit_start=date.fromisoformat(scaler['fit_start'])
        fit_index=bisect_left(calendar,fit_start)
        if fit_index >= len(calendar)-1:
            raise ValueError('signal scaler fit window is not fully covered')
        read_start=calendar[min(start_index-warmup,fit_index)]
    read_start_index=calendar.index(read_start)
    read_end=actual_end
    sentinel=calendar[end_index+1]
    if not _calendar_covers(coverage, read_start, sentinel):
        raise ValueError('calendar coverage does not cover selected warm-up, interval, and sentinel')
    selected_symbols=(declared if requested_ids is None and declared else
                      None if requested_ids is None else
                      tuple(symbol.split('.')[-1] for symbol in requested_ids))
    panel=_load_adjusted_panel(
        data,dataset_id,
        factor_start=factor_start,factor_end=factor_end,
        code_changes_path=market_evidence(changes_name),stock_basic_dir=source_ref(stock_dir)[0],
        symbols=selected_symbols,date_start=read_start,date_end=read_end,
        factor_template=adjustments['template'],
        stock_basic_template=securities['template'],
        read=read, as_of=query.as_of)
    for item in panel.source_hashes:
        hashes[item.path]=item.sha256
        market_files[item.path]=item.sha256
    scope = dict(scope)
    scope['calendar_start'] = calendar_start.isoformat()
    scope['calendar_end'] = calendar[-2].isoformat()
    if requested_ids is None and declared_ids and set(normalize_security_id(symbol) for symbol in panel.symbols) != set(declared_ids):
        raise ValueError('declared security scope differs from supplied historical source')
    if tuple(calendar[read_start_index:end_index+1]) != panel.calendar:
        raise ValueError('price dates do not cover selected warm-up and query interval')
    start,end=query.start,query.end
    as_of=query.as_of
    if as_of is not None and as_of < actual_end:
        raise ValueError('data as_of precedes query end')
    calendar = tuple(calendar[read_start_index:end_index+2])
    # Each requested code/year cache is explicit evidence, including successful empty results.
    coverage_template=inputs['distributions']['template']
    observations=[]; facts={}
    selected_codes=tuple(panel.symbols) if query.accounting == 'account' and query.purpose == 'trade' else ()
    # One batched read replaces a query per (security, year) distribution.
    dividend_names=tuple(coverage_template.format(symbol=normalize_security_id(code),year=year)
                         for code in selected_codes
                         for year in range(read_start.year, actual_end.year + 1))
    if dividend_names:
        prefetched_facts.update(data.facts(dividend_names))
    unfetched=read
    def read(name):
        if name in prefetched_facts:
            return prefetched_facts[name]
        return unfetched(name)
    for code in selected_codes:
      for year in range(read_start.year, actual_end.year + 1):
        name=coverage_template.format(symbol=normalize_security_id(code),year=year)
        path=market_evidence(name); payload=read(name)
        records, _ = validate_facts(payload, kind='dividend',
            code=normalize_security_id(code), start=None, end=None, year=str(year))
        for row,record in enumerate(records):
            try:
                event=normalize_dividend_records([{**record,'code':normalize_security_id(code)}])[0]
            except ValueError as error:
                raise ValueError(f'{name}, record {row}: {error}') from error
            event=replace(event,code=code)
            if event.registration_date is not None and read_start<=event.registration_date<=actual_end:
                if not event.executable: raise ValueError('corporate action settlement evidence incomplete')
                if not record.get('announce_date') or not record.get('registration_date'):
                    raise ValueError('cash distribution identity dates are required')
                distribution_id=f"{code}:{record['announce_date']}:{record['registration_date']}"
                source=canonical_hash({'file':name,'row':row,'hash':hashes[str(path)]})
                observations.append((source,distribution_id,event))
                cash_only=(event.stock_dividend_per_share == 0 and event.reserve_to_stock_per_share == 0)
                if query.tax == 'none':
                    # Research holds a valued share claim until its sourced tradable date.
                    credit = None if cash_only else event.stock_market_date.isoformat()
                    facts[(code,distribution_id)]=((credit,None,None),
                        [(hashes[str(path)],hashes[str(path)])])
                elif cash_only:
                    facts[(code,distribution_id)]=((None,Decimal('1'),Decimal('0')),
                        [(hashes[str(path)],hashes[str(path)])])
                else:
                    for item in inputs.get('action_facts') or ():
                        if item.get('source_file') == name and item.get('source_row') == row:
                            credit_date=item.get('credit_date')
                            credit_source=item.get('credit_source_file')
                            if not isinstance(credit_date,str) or not credit_date.strip():
                                raise ValueError('noncash corporate action requires a valid credit date')
                            try:
                                parsed_credit_date=date.fromisoformat(credit_date)
                            except ValueError as error:
                                raise ValueError('noncash corporate action credit date is invalid') from error
                            if parsed_credit_date.isoformat()!=credit_date:
                                raise ValueError('noncash corporate action credit date is invalid')
                            if not isinstance(credit_source,str) or not credit_source.strip():
                                raise ValueError('noncash corporate action requires a credit source file')
                            terms=(credit_date,Decimal(item['stock_nominal_per_share']),
                                   Decimal(item['reserve_taxable_per_share']))
                            tax_source=hashes[str(evidence(item['tax_source_file']))]
                            facts[(code,distribution_id)]=(terms,[(hashes[str(path)],tax_source)])
                            market_evidence(credit_source)
                            break
                    if (code,distribution_id) not in facts:
                        raise ValueError(f'{name}, record {row}: noncash corporate action requires sourced credit and tax facts')
    policy_file=evidence(policy_name)
    policy=read(policy_name)
    if policy['schema']!=1 or policy['investor']!='domestic_individual_unrestricted_a_share':
        raise ValueError('unsupported investor account policy')
    for source in policy['sources']:
        source_name=related_name(policy_name,source['file'])
        path=evidence(source_name)
        if hashes[str(path)]!=source['sha256']: raise ValueError('policy source hash mismatch')
    policy_hash=hashes[str(policy_file)]
    fees=FeePolicy.from_mapping(policy['fees'],policy_hash)
    taxes=TaxPolicy.from_mapping(policy['tax'],policy_hash)
    if query.tax == 'fifo' and start<taxes.effective: raise ValueError('requested start precedes supported tax effective date')
    day_inputs={day:[] for day in calendar[:-1]}
    for action in reconcile_corporate_actions(observations,{code:code for code in selected_codes}):
        terms,sources=facts[(action.security_id,action.distribution_id)]
        credit,nominal,reserve=terms
        output_code=(query.symbols[requested_ids.index(normalize_security_id(action.security_id))]
                     if requested_ids is not None else action.event.code)
        event=replace(action.event,code=output_code)
        source_hash=canonical_hash({'observations':[source for source,_ in action.observations],'sources':sources})
        tax_hash=canonical_hash({'sources':sources,'policy':policy_hash})
        TaxLedger(taxes, enabled=query.tax == 'fifo').register(action.distribution_id,event,nominal,reserve,tax_hash,
            credit_date=None if credit is None else date.fromisoformat(credit))
        day_inputs[event.registration_date].append(RegistrationAction(action.distribution_id,event,source_hash,
            None if credit is None else date.fromisoformat(credit),nominal,reserve,tax_hash if query.tax == 'fifo' else None))
    field_data={}
    if extra:
        import pyarrow as pa
        field_data={name:np.full(panel.raw_close.shape,np.nan) for name in extra}
        if daily_extra:
            import pyarrow.compute as pc
            columns=['code','date',*sorted({spec['column'] for spec in daily_extra.values()})]
            definition = data.definition(bars_dir[5:])
            def day_value(day):
                return day if definition.columns['date'] == 'DATE' else day.isoformat()
            aliases=sorted({alias for code in panel.symbols for alias in (code,normalize_security_id(code))})
            table=data.table(bars_dir, columns=columns, filters=(Filter('code','in',aliases),
                Filter('date','ge',day_value(panel.calendar[0])),Filter('date','le',day_value(panel.calendar[-1]))))
            for name,spec in daily_extra.items():
                kind=table.schema.field(spec['column']).type
                if not (pa.types.is_integer(kind) or pa.types.is_floating(kind) or pa.types.is_decimal(kind)):
                    raise ValueError('declared field column must be numeric: '+name)
            if table.num_rows > 0:
                codes={normalize_security_id(symbol):i for i,symbol in enumerate(panel.symbols)}
                n_days=len(panel.calendar)
                code_dict=table.column('code').combine_chunks().dictionary_encode()
                dict_vals=code_dict.dictionary.to_pylist()
                mapped=np.full(len(dict_vals),-1,dtype=np.int32)
                for idx,raw_code in enumerate(dict_vals):
                    if raw_code is not None:
                        row_i=codes.get(normalize_security_id(str(raw_code)))
                        if row_i is not None:
                            mapped[idx]=row_i
                code_null=code_dict.indices.is_null().to_numpy(zero_copy_only=False)
                row_idx=mapped[code_dict.indices.fill_null(0).to_numpy(zero_copy_only=False)]
                if code_null.any() or (row_idx < 0).any():
                    raise ValueError('numeric field row outside selected price scope')
                date_pa=pa.array([day.isoformat() for day in panel.calendar],type=pa.string())
                date_col=table.column('date').combine_chunks()
                if not pa.types.is_string(date_col.type):
                    date_col=pc.cast(date_col,pa.string())
                col_idx_pa=pc.index_in(date_col,value_set=date_pa)
                if col_idx_pa.null_count:
                    raise ValueError('numeric field row outside selected price scope')
                col_idx=col_idx_pa.to_numpy(zero_copy_only=False)
                flat=row_idx.astype(np.int64)*n_days+col_idx.astype(np.int64)
                if np.unique(flat).size != flat.size:
                    raise ValueError('duplicate numeric field security/date')
                for name,spec in daily_extra.items():
                    col=table.column(spec['column']).combine_chunks()
                    v_null=col.is_null().to_numpy(zero_copy_only=False)
                    f64=col if pa.types.is_float64(col.type) else pc.cast(col,pa.float64())
                    vals=f64.to_numpy(zero_copy_only=False)
                    bad=v_null | (~np.isfinite(vals))
                    if bad.any():
                        bad_pos=int(np.flatnonzero(bad)[0])
                        bad_code=normalize_security_id(panel.symbols[int(row_idx[bad_pos])])
                        bad_day=panel.calendar[int(col_idx[bad_pos])]
                        raise ValueError(f'numeric field missing/nonfinite: {name}, {bad_code}, {bad_day}')
                    field_data[name][row_idx,col_idx]=vals
            for name in daily_extra:
                if np.any(np.isfinite(panel.raw_close)&~np.isfinite(field_data[name])):
                    raise ValueError('numeric field lacks aligned observed price rows: '+name)
        if facts_extra:
            import pyarrow.compute as pc
            from plugins.data import _effective, _known_at
            grouped={}
            for name,spec in facts_extra.items(): grouped.setdefault(spec['file'],[]).append(name)
            codes={normalize_security_id(symbol):i for i,symbol in enumerate(panel.symbols)}
            ids=list(codes)
            aliases=list(dict.fromkeys([*ids,*[code.split('.')[-1] for code in ids]]))
            tz_shanghai = ZoneInfo('Asia/Shanghai')
            cal_ord = np.fromiter((day.toordinal() for day in panel.calendar), dtype=np.int64, count=len(panel.calendar))
            cal_us = np.fromiter(
                (_dt_us(datetime.combine(day, time(15), tzinfo=tz_shanghai)) for day in panel.calendar),
                dtype=np.int64, count=len(panel.calendar),
            )
            t_len = len(panel.calendar)
            for file_name,names in grouped.items():
                columns=set()
                for name in names:
                    spec=facts_extra[name]
                    columns.update((spec['code'],spec['effective'],spec['known'],spec['column']))
                projected = ', '.join('"' + column.replace('"', '""') + '"' for column in sorted(columns))
                code_columns=sorted({facts_extra[name]['code'] for name in names})
                # The filter has to normalize exactly like normalize_security_id:
                # trim() strips spaces only, so a provider that pads with tabs or
                # newlines would lose the row before Python ever sees it.
                blank = r'^\s+|\s+$'
                def normalized(column):
                    quoted = '"' + column.replace('"', '""') + '"'
                    return ("regexp_replace(lower(CAST(" + quoted + " AS VARCHAR)), '"
                            + blank + "', '', 'g')")
                conditions = ' OR '.join(normalized(column) + ' IN ?' for column in code_columns)
                relation = '"' + file_name[5:].replace('"', '""') + '"'
                table=data.scan(SQLQuery(f'SELECT {projected} FROM {relation} WHERE {conditions} ORDER BY {projected}',
                                         tuple(aliases for _ in code_columns))).table
                hashes[file_name] = _digest(table)
                market_files[file_name] = account_files[file_name] = hashes[file_name]
                for name in names:
                    kind=table.schema.field(facts_extra[name]['column']).type
                    if not (pa.types.is_integer(kind) or pa.types.is_floating(kind) or pa.types.is_decimal(kind)):
                        raise ValueError('declared fact column must be numeric: '+name)
                if table.num_rows == 0:
                    continue
                # Normalize unique codes once per code column (instead of per row).
                code_row_idx = {}
                for col_name in code_columns:
                    d_arr = table.column(col_name).combine_chunks().dictionary_encode()
                    dict_vals = d_arr.dictionary.to_pylist()
                    mapped = np.full(len(dict_vals), -1, dtype=np.int32)
                    for idx, raw_code in enumerate(dict_vals):
                        if raw_code is not None:
                            norm = normalize_security_id(str(raw_code))
                            row_i = codes.get(norm)
                            if row_i is not None:
                                mapped[idx] = row_i
                    indices = d_arr.indices
                    null_mask = indices.is_null().to_numpy(zero_copy_only=False)
                    idx_np = indices.fill_null(0).to_numpy(zero_copy_only=False)
                    row_arr = mapped[idx_np]
                    if null_mask.any():
                        row_arr = np.where(null_mask, -1, row_arr)
                    code_row_idx[col_name] = row_arr
                # Group fields sharing (code, effective, known) so sort/dedup/searchsorted runs once.
                by_key = {}
                for name in names:
                    spec = facts_extra[name]
                    by_key.setdefault((spec['code'], spec['effective'], spec['known']), []).append(name)
                for (code_col, eff_col, known_col), group_names in by_key.items():
                    row_all = code_row_idx[code_col]
                    keep = row_all >= 0
                    if not keep.any():
                        continue
                    sub_table = table if keep.all() else table.filter(pa.array(keep))
                    r_sub = row_all if keep.all() else row_all[keep]
                    # Parse unique effective dates and known timestamps once.
                    eff_dict = sub_table.column(eff_col).combine_chunks().dictionary_encode()
                    if eff_dict.indices.null_count:
                        raise ValueError(f"market fact columns are invalid: {group_names[0]}")
                    eff_vals = eff_dict.dictionary.to_pylist()
                    try:
                        eff_ords = np.fromiter((_effective(v).toordinal() for v in eff_vals),
                                               dtype=np.int64, count=len(eff_vals))
                    except (TypeError, ValueError) as error:
                        raise ValueError(f"market fact columns are invalid: {group_names[0]}") from error
                    eff_arr = eff_ords[eff_dict.indices.to_numpy(zero_copy_only=False)]

                    knw_dict = sub_table.column(known_col).combine_chunks().dictionary_encode()
                    if knw_dict.indices.null_count:
                        raise ValueError(f"market fact columns are invalid: {group_names[0]}")
                    knw_vals = knw_dict.dictionary.to_pylist()
                    try:
                        knw_us_map = np.fromiter((_dt_us(_known_at(v)) for v in knw_vals),
                                                 dtype=np.int64, count=len(knw_vals))
                    except (TypeError, ValueError) as error:
                        raise ValueError(f"market fact columns are invalid: {group_names[0]}") from error
                    knw_arr = knw_us_map[knw_dict.indices.to_numpy(zero_copy_only=False)]

                    # Validate numeric values before sorting/filling.
                    val_cols = []
                    for name in group_names:
                        col = sub_table.column(facts_extra[name]['column']).combine_chunks()
                        v_null = col.is_null().to_numpy(zero_copy_only=False)
                        try:
                            f64 = col if pa.types.is_float64(col.type) else pc.cast(col, pa.float64())
                            v_arr = f64.to_numpy(zero_copy_only=False)
                        except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                            raw_list = col.to_pylist()
                            v_arr = np.empty(len(raw_list), dtype=np.float64)
                            for pos, raw_v in enumerate(raw_list):
                                if raw_v is None:
                                    v_arr[pos] = np.nan
                                else:
                                    try:
                                        v_arr[pos] = float(raw_v)
                                    except (TypeError, ValueError, OverflowError) as error:
                                        raise ValueError(f'numeric fact is invalid: {name}, {ids[int(r_sub[pos])]}') from error
                        bad_nf = (~v_null) & (~np.isfinite(v_arr))
                        if bad_nf.any():
                            bad_pos = int(np.flatnonzero(bad_nf)[0])
                            raise ValueError(f'numeric fact is nonfinite: {name}, {ids[int(r_sub[bad_pos])]}')
                        val_cols.append((name, v_arr, v_null))

                    order_idx = np.lexsort((knw_arr, eff_arr, r_sub))
                    r_s = r_sub[order_idx]
                    eff_s = eff_arr[order_idx]
                    knw_s = knw_arr[order_idx]
                    if len(r_s) > 1:
                        dups = (r_s[1:] == r_s[:-1]) & (eff_s[1:] == eff_s[:-1]) & (knw_s[1:] == knw_s[:-1])
                        if dups.any():
                            bad_r = int(r_s[int(np.flatnonzero(dups)[0]) + 1])
                            raise ValueError(f"duplicate market fact identity: {group_names[0]}, {ids[bad_r]}")

                    starts = np.maximum(
                        np.searchsorted(cal_ord, eff_s, side='left'),
                        np.searchsorted(cal_us, knw_s, side='left'),
                    )
                    changes = np.flatnonzero(np.diff(r_s)) + 1
                    seg_starts = np.empty(len(changes) + 1, dtype=np.intp)
                    seg_starts[0] = 0
                    seg_starts[1:] = changes
                    seg_ends = np.empty(len(changes) + 1, dtype=np.intp)
                    seg_ends[:-1] = changes
                    seg_ends[-1] = len(r_s)
                    starts_list = starts.tolist()
                    seg_bounds = list(zip(r_s[seg_starts].tolist(), seg_starts.tolist(), seg_ends.tolist()))
                    for name, v_arr, v_null in val_cols:
                        out = field_data[name]
                        v_list = v_arr[order_idx].tolist()
                        n_list = v_null[order_idx].tolist()
                        for row_i, lo, hi in seg_bounds:
                            end = t_len
                            for k in range(hi - 1, lo - 1, -1):
                                s = starts_list[k]
                                if s < end:
                                    if not n_list[k]:
                                        out[row_i, s:end] = v_list[k]
                                    end = s
                                    if end == 0:
                                        break
    if query.symbols is not None:
        rows={normalize_security_id(symbol):index for index,symbol in enumerate(panel.symbols)}
        absent=[identity for identity in requested_ids if identity not in rows]
        if absent and query.accounting != 'research':
            raise ValueError('securities without observations in requested interval: '+', '.join(absent))
        quality={'missing_prices':[],'outside_period':[],'renamed_aliases':[]}
        changes=read(changes_name)['events'] if absent else []
        if absent:
            # Each absent identity needs the same security fact twice: once for
            # its evidence hash and once for its payload. Reading it per identity
            # cost two table scans each; one batched read answers both.
            prefetched_facts.update(data.facts(
                [securities['template'].format(symbol=identity) for identity in absent]))
        for identity in absent:
            name=securities['template'].format(symbol=identity)
            market_evidence(name)
            records,_=validate_facts(read(name),kind='security',code=identity,start=None,end=None,year=None)
            stock=records[0]
            if stock['listing_date']>actual_end.isoformat() or stock['delisting_date'] and stock['delisting_date']<read_start.isoformat():
                category='outside_period'
            elif any(c['old_code']==identity.split('.')[-1] and c['factor_basis_continuity_verified']
                     and normalize_security_id(c['new_code']) in rows for c in changes):
                category='renamed_aliases'
            else:
                category='missing_prices'
            quality[category].append(query.symbols[requested_ids.index(identity)])
        scope['data_quality']=quality
        order=tuple(rows.get(identity) for identity in requested_ids)
        output_symbols=tuple(query.symbols)
        output_by_id=dict(zip(requested_ids,output_symbols))
        dest_idx=np.fromiter((index for index,old in enumerate(order) if old is not None),dtype=np.intp)
        src_idx=np.fromiter((old for old in order if old is not None),dtype=np.intp)
        def reorder(values):
            output=np.full((len(order),values.shape[1]),False if values.dtype==bool else np.nan,dtype=values.dtype)
            if dest_idx.size:
                output[dest_idx]=values[src_idx]
            return output
        from core.calculation import FactorEvent, ListingAnchorEvidence
        panel=replace(panel,symbols=output_symbols,
            names=tuple(panel.names[index] if index is not None else symbol for symbol,index in zip(output_symbols,order)),
            raw_open=reorder(panel.raw_open),raw_high=reorder(panel.raw_high),
            raw_low=reorder(panel.raw_low),raw_close=reorder(panel.raw_close),
            volume=reorder(panel.volume),amount=reorder(panel.amount),
            back_factor=reorder(panel.back_factor),traded_bar=reorder(panel.traded_bar),
            signal_close=reorder(panel.signal_close),
            factor_events=tuple(FactorEvent(output_by_id[normalize_security_id(event.code)],
                                            event.effective_date, event.fore_factor, event.back_factor)
                                for event in panel.factor_events),
            listing_anchors=tuple(ListingAnchorEvidence(output_by_id[normalize_security_id(anchor.code)],
                                                        anchor.listing_date, anchor.source_file, anchor.source_sha256)
                                  for anchor in panel.listing_anchors))
        field_data={name:reorder(values) for name,values in field_data.items()}
    data_hash=canonical_hash({'accounting':query.accounting,'files':market_files,'symbols':panel.symbols,'universe':scope['universe'],
        'tax':query.tax,'inputs':inputs,'price_basis':'backward-factor-signal-index','fields':manifest.get('fields',{})})
    scope['delistings']=_delisting_evidence(data, panel.symbols)
    return (panel, calendar, {day: tuple(actions) for day, actions in day_inputs.items()},
            hashes, data_hash, {'policy': policy, 'source_hash': policy_hash},
            canonical_hash({'files': account_files, 'facts': [
                (identity, tuple(None if value is None else str(value) for value in terms), sources)
                for identity, (terms, sources) in sorted(facts.items())]}),
            field_data, scope, plugins)

def _prepare_raw_dataset(data, query):
    import pyarrow as pa
    compare_only = query.purpose == "compare"
    required = tuple(query.fields) if compare_only else EXECUTION_FIELDS
    if query.frequency != "daily" or query.price_basis != "raw":
        raise ValueError("raw market queries require daily frequency")
    if not set(query.fields) <= set(required):
        raise ValueError("raw market fields must be OHLCVA")
    manifest = data.manifest(query.dataset)
    calendar_name = manifest.get("calendar")
    if not isinstance(calendar_name, str):
        raise ValueError("daily dataset calendar is required")
    calendar_payload = data.calendar(query.dataset)
    sessions, coverage = _calendar_facts(calendar_payload)
    if query.start not in sessions or query.end not in sessions:
        raise ValueError("requested interval is outside historical snapshot")
    start_index = sessions.index(query.start)
    end_index = sessions.index(query.end)
    if end_index + 1 >= len(sessions):
        raise ValueError("daily dataset must provide a following session")
    first_index = max(0, start_index - query.history + 1)
    run_days = sessions[first_index:end_index + 1]
    read_days = run_days + (sessions[end_index + 1],)
    if not _calendar_covers(coverage, run_days[0], read_days[-1]):
        raise ValueError("calendar coverage does not cover raw query warm-up, interval, and sentinel")
    needed_years = {str(day.year) for day in read_days}
    start_value = run_days[0]
    end_value = run_days[-1]
    scope = dict(manifest["scope"])
    declared = tuple(scope.get("symbols", ()))
    if not declared:
        raise ValueError("daily dataset symbols are required")
    declared_ids = {normalize_security_id(symbol) for symbol in declared}
    if query.symbols is not None:
        requested_ids = tuple(normalize_security_id(symbol) for symbol in query.symbols)
        if not set(requested_ids) <= declared_ids:
            raise ValueError("requested symbols are outside supplied dataset")
        symbols = tuple(query.symbols)
    else:
        symbols = declared
        requested_ids = tuple(normalize_security_id(symbol) for symbol in symbols)
    # Read both the requested spelling and the declared spelling.  Providers
    # may write 600036 or sh.600036 for the same canonical identity.
    selected_ids = set(requested_ids)
    read_symbols = tuple(sorted(selected_ids | {
        symbol for symbol in declared if normalize_security_id(symbol) in selected_ids
    }))
    rows = {}
    source_hashes = {}
    level_codes = _level_series_codes(data)
    reference = manifest['inputs']['bars']
    definition=data.definition(reference[5:])
    names=set(definition.columns)
    if not {'code','date',*query.fields} <= names:
        raise ValueError('daily table fields are incomplete')
    columns=list(dict.fromkeys(['code','date',*required,*query.fields,*(['tradestatus'] if 'tradestatus' in names else [])]))
    date_value=start_value if definition.columns['date']=='DATE' else start_value.isoformat()
    end_value_for_filter=end_value if definition.columns['date']=='DATE' else end_value.isoformat()
    table=data.table(reference,columns=columns,filters=(Filter('code','in',read_symbols),
        Filter('date','ge',date_value),Filter('date','le',end_value_for_filter)))
    source_hashes[reference]=_digest(table)
    for row in table.to_pylist():
        key = (normalize_security_id(str(row.get("code"))), str(row.get("date")))
        if not key[0] or key[0] == "None":
            raise ValueError("daily row code is required")
        day = date.fromisoformat(key[1])
        value = dict(row)
        if key in rows:
            previous = rows[key]
            for field, item in value.items():
                if field == 'code':
                    continue
                if previous.get(field) is not None and item is not None and previous[field] != item:
                    raise ValueError(f'conflicting daily input: {key} {field}')
                if previous.get(field) is None:
                    previous[field] = item
        else:
            rows[key] = value
    if not source_hashes:
        raise ValueError("daily dataset table is required")
    observed_span = {}
    for identity, day_text in rows:
        first, last = observed_span.get(identity, (day_text, day_text))
        observed_span[identity] = (min(first, day_text), max(last, day_text))
    history = {symbol: [] for symbol in symbols}
    prepared = []
    for column, day in enumerate(run_days):
        fields, bars = {}, {}
        opening, closing = {}, {}
        for symbol, identity in zip(symbols, requested_ids):
            row = rows.get((identity, day.isoformat()), {})
            values = {field: row.get(field) for field in required}
            # Before listing or after delisting the series simply has no row.
            # A hole inside its own span is a source defect, so name it here
            # rather than reporting an empty bar as an unknown trading state.
            span = observed_span.get(identity)
            if not row and not compare_only and not _outside_coverage(span, day):
                raise ValueError(
                    f"{identity} has no row on {day.isoformat()} inside its covered span "
                    f"{span[0]}..{span[1]}; the supplied series is incomplete")
            try:
                numbers = {
                    field: _float_or_nan(value, field, str(row.get("code")),
                                         str(day), positive=False)
                    for field, value in values.items()
                }
                if compare_only or not row:
                    traded = False
                else:
                    prices = tuple(numbers[field] for field in
                                   ("open", "high", "low", "close"))
                    traded = _traded_bar(row.get("tradestatus"), prices,
                                         numbers["volume"], numbers["amount"],
                                         level_series=_is_level_series(identity, level_codes))
            except _BarEvidenceError as exc:
                raise ValueError(f"{exc.reason}: {exc}") from exc
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(f"invalid daily bar: {exc}") from exc
            selected = {field: values[field] for field in query.fields}
            at = datetime.combine(day, time(15), tzinfo=ZoneInfo("Asia/Shanghai"))
            history_bar = HistoryBar(at, selected)
            history[symbol].append(history_bar)
            fields[symbol] = selected
            if traded and all(values[field] is not None for field in EXECUTION_FIELDS):
                bars[symbol] = Bar(symbol, day, *(float(values[field]) for field in EXECUTION_FIELDS))
            if not compare_only and all(math.isfinite(numbers[field]) for field in ("open", "close")):
                opening[symbol] = Decimal(str(values["open"]))
                closing[symbol] = Decimal(str(values["close"]))
        next_session = sessions[first_index + column + 1]
        frame = MarketFrame(
            datetime.combine(day, time(15), tzinfo=ZoneInfo("Asia/Shanghai")),
            "MARKET", fields, {"next_session": next_session.isoformat()},
            HistoryView.window(history, column + 1, query.history),
        )
        prepared.append(HistoryDay(
            day, frame, bars, {}, opening, closing, {}, {},
            sessions[first_index + column - 1] if column else date.min,
            (), {},
        ))
    for symbol, rows in history.items():
        history[symbol] = tuple(rows)
    scope["symbols"] = symbols
    scope['delistings'] = _delisting_evidence(data, symbols)
    scope["calendar_start"] = sessions[0].isoformat()
    scope["calendar_end"] = sessions[-2].isoformat()
    return Dataset(
        query.dataset, tuple(prepared), {"kind": "raw"},
        {"source_hashes": source_hashes, "price_basis": "raw",
         "data_hash": sha256(json.dumps(source_hashes, sort_keys=True,
                                        separators=(',', ':')).encode()).hexdigest()},
        scope, tuple(run_days) + (sessions[end_index + 1],), query.fields, query.history,
    )


_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _dt_us(dt: datetime) -> int:
    delta = dt.astimezone(timezone.utc) - _EPOCH_UTC
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _ffill_shifted(values: np.ndarray, valid: np.ndarray) -> np.ndarray:
    """Most recent valid observation strictly before each column."""
    n, t = valid.shape
    out = np.full((n, t), np.nan, dtype=np.float64)
    if t <= 1:
        return out
    idx = np.where(valid[:, :-1], np.arange(t - 1, dtype=np.int32)[None, :], -1)
    np.maximum.accumulate(idx, axis=1, out=idx)
    has = idx >= 0
    rows = np.broadcast_to(np.arange(n, dtype=np.int32)[:, None], (n, t - 1))
    out[:, 1:][has] = values[rows[has], idx[has]]
    return out


def _as_decimal(value: float) -> Decimal:
    return Decimal(str(value))


def _as_float(value: float) -> float:
    return value


def _as_str(value: float) -> str:
    return str(value)


class _ColumnCellView(Mapping):
    """Read-only per-(symbol, day) mapping backed directly by columnar matrices."""

    __slots__ = ("_sources", "_field_names", "_row", "_col")
    _readonly_view = True

    def __init__(self, sources, field_names, row, col):
        self._sources = sources
        self._field_names = field_names
        self._row = row
        self._col = col

    def __getitem__(self, name):
        arr = self._sources.get(name)
        if arr is None:
            raise KeyError(name)
        val = float(arr[self._row, self._col])
        return val if math.isfinite(val) else None

    def __contains__(self, name):
        return name in self._sources

    def __iter__(self):
        return iter(self._field_names)

    def __len__(self):
        return len(self._field_names)


class _ColumnFieldsView(Mapping):
    """Read-only per-day symbol->fields view sharing underlying NumPy arrays."""

    __slots__ = ("_symbols", "_sym_index", "_row_indices", "_sources", "_field_names", "_col")
    _readonly_view = True
    _columnar = True

    def __init__(self, symbols, sym_index, row_indices, sources, field_names, col):
        self._symbols = symbols
        self._sym_index = sym_index
        self._row_indices = row_indices
        self._sources = sources
        self._field_names = field_names
        self._col = col

    def __getitem__(self, symbol):
        row = self._sym_index[symbol]
        return _ColumnCellView(self._sources, self._field_names, row, self._col)

    def __contains__(self, symbol):
        return symbol in self._sym_index

    def __iter__(self):
        return iter(self._symbols)

    def __len__(self):
        return len(self._symbols)

    def subset(self, symbols):
        if symbols == self._symbols:
            return self
        sym_index = {symbol: self._sym_index[symbol] for symbol in symbols}
        row_indices = np.fromiter(sym_index.values(), dtype=np.intp, count=len(symbols))
        return _ColumnFieldsView(symbols, sym_index, row_indices, self._sources, self._field_names, self._col)


class _SymbolHistorySeq(Sequence):
    """Lazy HistoryBar sequence slicing directly into columnar NumPy matrices."""

    __slots__ = ("_sources", "_field_names", "_timestamps", "_row", "_start", "_end")

    def __init__(self, sources, field_names, timestamps, row, start, end):
        self._sources = sources
        self._field_names = field_names
        self._timestamps = timestamps
        self._row = row
        self._start = start
        self._end = end

    def __len__(self):
        return self._end - self._start

    def __bool__(self):
        return self._end > self._start

    def __getitem__(self, index):
        n = self._end - self._start
        if isinstance(index, slice):
            s, e, step = index.indices(n)
            if step == 1:
                return _SymbolHistorySeq(
                    self._sources, self._field_names, self._timestamps,
                    self._row, self._start + s, self._start + e,
                )
            return tuple(
                HistoryBar(self._timestamps[self._start + i],
                           _ColumnCellView(self._sources, self._field_names, self._row, self._start + i))
                for i in range(s, e, step)
            )
        if index < 0:
            index += n
        if index < 0 or index >= n:
            raise IndexError("history index out of range")
        col = self._start + index
        return HistoryBar(self._timestamps[col], _ColumnCellView(self._sources, self._field_names, self._row, col))

    def __iter__(self):
        sources, names, timestamps, row = self._sources, self._field_names, self._timestamps, self._row
        for col in range(self._start, self._end):
            yield HistoryBar(timestamps[col], _ColumnCellView(sources, names, row, col))

    def __eq__(self, other):
        if isinstance(other, _SymbolHistorySeq):
            if (self._sources is other._sources and self._field_names == other._field_names
                    and self._timestamps is other._timestamps and self._row == other._row
                    and self._start == other._start and self._end == other._end):
                return True
            return len(self) == len(other) and all(a == b for a, b in zip(self, other))
        if isinstance(other, tuple):
            return len(self) == len(other) and all(a == b for a, b in zip(self, other))
        return NotImplemented


class _ColumnHistoryView(Mapping):
    """Read-only per-day symbol->HistoryBar sequence backed by columnar matrices."""

    __slots__ = ("_symbols", "_sym_index", "_row_indices", "_sources", "_field_names", "_timestamps", "_start", "_end")
    _readonly_view = True
    _columnar = True

    def __init__(self, symbols, sym_index, row_indices, sources, field_names, timestamps, start, end):
        self._symbols = symbols
        self._sym_index = sym_index
        self._row_indices = row_indices
        self._sources = sources
        self._field_names = field_names
        self._timestamps = timestamps
        self._start = start
        self._end = end

    def __getitem__(self, symbol):
        row = self._sym_index[symbol]
        return _SymbolHistorySeq(self._sources, self._field_names, self._timestamps, row, self._start, self._end)

    def __contains__(self, symbol):
        return symbol in self._sym_index

    def __iter__(self):
        return iter(self._symbols)

    def __len__(self):
        return len(self._symbols)

    def subset(self, symbols):
        if symbols == self._symbols:
            return self
        sym_index = {symbol: self._sym_index[symbol] for symbol in symbols}
        row_indices = np.fromiter(sym_index.values(), dtype=np.intp, count=len(symbols))
        return _ColumnHistoryView(
            symbols, sym_index, row_indices, self._sources,
            self._field_names, self._timestamps, self._start, self._end,
        )


class _ColumnBarsView(Mapping):
    """Read-only per-day symbol->Bar mapping backed by execution price columns."""

    __slots__ = ("_symbols", "_sym_index", "_day", "_exec_cols", "_mask")
    _readonly_view = True

    def __init__(self, symbols, sym_index, day, exec_cols, mask):
        self._symbols = symbols
        self._sym_index = sym_index
        self._day = day
        self._exec_cols = exec_cols
        self._mask = mask

    def __getitem__(self, symbol):
        idx = self._sym_index.get(symbol)
        if idx is None or not self._mask[idx]:
            raise KeyError(symbol)
        o, h, l, c, v, a = self._exec_cols
        return Bar(symbol, self._day, float(o[idx]), float(h[idx]), float(l[idx]),
                   float(c[idx]), float(v[idx]), float(a[idx]))

    def __contains__(self, symbol):
        idx = self._sym_index.get(symbol)
        return idx is not None and bool(self._mask[idx])

    def __iter__(self):
        symbols = self._symbols
        for idx in np.flatnonzero(self._mask):
            yield symbols[idx]

    def __len__(self):
        return int(np.count_nonzero(self._mask))

    def __bool__(self):
        return bool(self._mask.any())


class _ColumnScalarView(Mapping):
    """Read-only per-day symbol->scalar mapping with lazy type conversion."""

    __slots__ = ("_symbols", "_sym_index", "_values", "_mask", "_convert")
    _readonly_view = True

    def __init__(self, symbols, sym_index, values, mask, convert):
        self._symbols = symbols
        self._sym_index = sym_index
        self._values = values
        self._mask = mask
        self._convert = convert

    def __getitem__(self, symbol):
        idx = self._sym_index.get(symbol)
        if idx is None or not self._mask[idx]:
            raise KeyError(symbol)
        return self._convert(float(self._values[idx]))

    def __contains__(self, symbol):
        idx = self._sym_index.get(symbol)
        return idx is not None and bool(self._mask[idx])

    def __iter__(self):
        symbols = self._symbols
        for idx in np.flatnonzero(self._mask):
            yield symbols[idx]

    def __len__(self):
        return int(np.count_nonzero(self._mask))

    def __bool__(self):
        return bool(self._mask.any())


def _prepare_dataset(data, query):
    if query.price_basis == "raw":
        return _prepare_raw_dataset(data, query)
    from core.calculation import Calculation, FeePolicy, TaxPolicy
    panel, calendar, account_inputs, hashes, data_hash, policy, account_hash, field_data, scope, plugins = _load_dataset(data, query)
    end_index = max(index for index, day in enumerate(calendar[:-1]) if day <= query.end)
    run_calendar = calendar[:end_index + 2]
    t_len = end_index + 1
    amount_liquidity = Calculation.own_day_rolling_mean(panel.amount, LIQUIDITY_WINDOW, panel.traded_bar)
    volume_liquidity = Calculation.own_day_rolling_mean(panel.volume, LIQUIDITY_WINDOW, panel.traded_bar)
    sources = {"open": panel.raw_open, "high": panel.raw_high, "low": panel.raw_low,
               "close": panel.raw_close, "volume": panel.volume, "amount": panel.amount,
               "signal_close": panel.signal_close, **field_data}
    field_names = tuple(query.fields)
    query_sources = {name: sources[name] for name in field_names}
    symbols = tuple(panel.symbols)
    sym_index = {symbol: row for row, symbol in enumerate(symbols)}
    tz_shanghai = ZoneInfo("Asia/Shanghai")
    timestamps = tuple(datetime.combine(day, time(15), tzinfo=tz_shanghai) for day in run_calendar[:-1])

    complete = np.isfinite(sources[EXECUTION_FIELDS[0]][:, :t_len])
    for name in EXECUTION_FIELDS[1:]:
        complete &= np.isfinite(sources[name][:, :t_len])
    active = (complete & panel.traded_bar[:, :t_len]) if query.accounting == "research" else complete

    prev_close = _ffill_shifted(panel.raw_close[:, :t_len], active)
    prev_close_mask = np.isfinite(prev_close)
    adv_valid = active & np.isfinite(amount_liquidity[:, :t_len])
    prev_adv = _ffill_shifted(amount_liquidity[:, :t_len], adv_valid)
    open_adv_mask = active & np.isfinite(prev_adv)
    vol_valid = active & np.isfinite(volume_liquidity[:, :t_len])
    prev_vol = _ffill_shifted(volume_liquidity[:, :t_len], vol_valid)
    open_vol_mask = active & np.isfinite(prev_vol)
    is_research = query.accounting == "research"
    bf_mask = np.isfinite(panel.back_factor[:, :t_len]) if is_research else None

    exec_mats = tuple(sources[name] for name in EXECUTION_FIELDS)
    prepared = []
    for column, day in enumerate(run_calendar[:-1]):
        at = timestamps[column]
        active_col = active[:, column]
        exec_cols = tuple(mat[:, column] for mat in exec_mats)
        fields_view = _ColumnFieldsView(symbols, sym_index, None, query_sources, field_names, column)
        start_col = max(0, column + 1 - query.history)
        history_view = _ColumnHistoryView(
            symbols, sym_index, None, query_sources, field_names, timestamps, start_col, column + 1,
        )
        context = {"next_session": run_calendar[column + 1].isoformat()}
        if is_research:
            context["back_factors"] = _ColumnScalarView(
                symbols, sym_index, panel.back_factor[:, column], bf_mask[:, column], _as_str,
            )
        frame = MarketFrame(at, "CN_EQUITY", fields_view, context, history_view)
        prepared.append(HistoryDay(
            day,
            frame,
            _ColumnBarsView(symbols, sym_index, day, exec_cols, active_col),
            _ColumnScalarView(symbols, sym_index, prev_close[:, column], prev_close_mask[:, column], _as_float),
            _ColumnScalarView(symbols, sym_index, panel.raw_open[:, column], active_col, _as_decimal),
            _ColumnScalarView(symbols, sym_index, panel.raw_close[:, column], active_col, _as_decimal),
            _ColumnScalarView(symbols, sym_index, prev_adv[:, column], open_adv_mask[:, column], _as_decimal),
            _ColumnScalarView(symbols, sym_index, amount_liquidity[:, column], adv_valid[:, column], _as_decimal),
            calendar[column - 1] if column else date.min,
            account_inputs[day],
            _ColumnScalarView(symbols, sym_index, prev_vol[:, column], open_vol_mask[:, column], _as_decimal),
        ))
    plugin_provenance = None
    if plugins:
        prepared, plugin_provenance = _apply_signal_plugins(prepared, plugins, query.start, query.end)
    provenance = {
        "source_hashes": hashes, "data_hash": data_hash,
        "accounting":query.accounting,
        "data_quality":scope.get('data_quality',{}),
        "position_unit":"adjusted_units" if query.accounting == 'research' else "shares",
        "tax": query.tax, "return_basis": "pretax_adjusted_research_after_costs" if query.accounting == 'research' else
            "pretax_after_costs" if query.tax == "none" else "after_personal_dividend_tax",
        "share_accounting": "embedded_in_adjusted_returns" if query.accounting == 'research' else
            "receivable_until_listing" if query.tax == "none" else "sourced_credit",
        "account_hash": account_hash, "state_start": calendar[0].isoformat(),
        "as_of": None if query.as_of is None else query.as_of.isoformat(),
        "query_semantics": "snapshot_replay",
    }
    if plugin_provenance is not None:
        provenance["signal_plugins"] = plugin_provenance
    return Dataset(
        query.dataset, tuple(prepared),
        {"fees": FeePolicy.from_mapping(policy["policy"]["fees"], policy["source_hash"]),
         "tax_policy": TaxPolicy.from_mapping(policy["policy"]["tax"], policy["source_hash"])},
        provenance, {**scope, "symbols": tuple(panel.symbols)},
        tuple(run_calendar), query.fields, query.history,
    )


def _apply_signal_plugins(records, plugins, start, end):
    from dataclasses import replace
    from protocol import HistoryBar, MarketFrame
    from importlib import import_module
    from plugins.data import Adapter
    from strategy import canonical_hash

    def names(value, label):
        value = tuple(value)
        if (not value or len(set(value)) != len(value)
                or any(not isinstance(field, str) or not field for field in value)):
            raise ValueError(f'{label} must be unique non-empty names')
        return value

    def projection(record, selected):
        fields = {}
        for symbol, values in record.frame.fields.items():
            if any(field not in values for field in selected):
                raise ValueError('signal plugin field is missing from strategy input')
            fields[symbol] = {field: values[field] for field in selected}
        history = {}
        for symbol, rows in record.frame.history.items():
            history[symbol] = tuple(
                HistoryBar(row.at, {field: row.fields[field] for field in selected})
                for row in rows
            )
        return replace(record.frame, fields=fields, history=history)

    def checked_output(original, output, selected):
        output = tuple(output)
        if len(output) != len(original):
            raise ValueError('signal plugin output length changed')
        for before, after in zip(original, output):
            if not isinstance(after, MarketFrame) or after.at != before.at:
                raise ValueError('signal plugin output timestamp changed')
            if tuple(after.fields) != tuple(before.fields):
                raise ValueError('signal plugin output symbols changed')
            for symbol in before.fields:
                if tuple(after.fields[symbol]) != selected:
                    raise ValueError('signal plugin output fields changed')
            if tuple(after.history) != tuple(before.history):
                raise ValueError('signal plugin output history symbols changed')
            for symbol in before.history:
                before_times = tuple(row.at for row in before.history[symbol])
                after_times = tuple(row.at for row in after.history[symbol])
                if after_times != before_times:
                    raise ValueError('signal plugin output history timestamps changed')
                current = next((row for row in after.history[symbol] if row.at == after.at), None)
                if current is not None and dict(current.fields) != dict(after.fields[symbol]):
                    raise ValueError('signal plugin output current frame/history differs')
        Adapter.validate(output, fields=selected)
        return output

    def merge(original, transformed, selected):
        output = []
        for record, frame in zip(original, transformed):
            fields = {symbol: dict(values) for symbol, values in record.frame.fields.items()}
            for symbol in fields:
                fields[symbol].update(frame.fields[symbol])
            history = {}
            for symbol, rows in record.frame.history.items():
                if tuple(row.at for row in rows) != tuple(row.at for row in frame.history[symbol]):
                    raise ValueError('signal plugin merge would discard history rows')
                changed = {row.at: row for row in frame.history[symbol]}
                history[symbol] = tuple(replace(row, fields={**row.fields, **changed[row.at].fields})
                                        for row in rows)
            output.append(replace(record, frame=replace(record.frame, fields=fields, history=history)))
        return tuple(output)

    if not isinstance(plugins, dict) or set(plugins) - {'adapter', 'scaler'}:
        raise ValueError('unsupported signal plugin declaration')
    provenance = {}
    adapter_spec = plugins.get('adapter')
    if adapter_spec is not None:
        if (not isinstance(adapter_spec, dict)
                or set(adapter_spec) - {'module', 'method', 'fields', 'params'}
                or adapter_spec.get('method') not in {'validate', 'align'}
                or not adapter_spec.get('fields')):
            raise ValueError('signal adapter requires module, method, fields, and params')
        module_name = adapter_spec.get('module')
        if not isinstance(module_name, str) or ':' not in module_name:
            raise ValueError('signal adapter module must be explicit')
        module, name = adapter_spec['module'].split(':', 1)
        adapter = getattr(import_module(module), name)
        method = getattr(adapter, adapter_spec['method'], None)
        if not callable(method):
            raise ValueError('signal adapter method is not callable')
        selected_fields = names(adapter_spec['fields'], 'signal adapter fields')
        params = dict(adapter_spec.get('params', {}))
        signal_frames = tuple(projection(record, selected_fields) for record in records)
        if adapter_spec['method'] == 'align':
            transformed = method(signal_frames, tuple(frame.at for frame in signal_frames), **params)
        else:
            transformed = method(signal_frames, **params)
        transformed = checked_output(signal_frames, transformed, selected_fields)
        merged = merge(records, transformed, selected_fields)
        provenance['adapter'] = {
            'module': module_name, 'method': adapter_spec['method'],
            'fields': selected_fields,
        }
        records = merged

    scaler_spec = plugins.get('scaler')
    if scaler_spec is not None:
        if (not isinstance(scaler_spec, dict)
                or set(scaler_spec) - {'module', 'fields', 'fit_start', 'fit_end', 'params'}
                or not scaler_spec.get('module') or not scaler_spec.get('fields')
                or not isinstance(scaler_spec.get('fit_start'), str)
                or not isinstance(scaler_spec.get('fit_end'), str)):
            raise ValueError('signal scaler requires module, fields, fit_start, fit_end, and params')
        try:
            fit_start = date.fromisoformat(scaler_spec['fit_start'])
            fit_end = date.fromisoformat(scaler_spec['fit_end'])
        except ValueError as error:
            raise ValueError('signal scaler fit dates are invalid') from error
        if fit_end >= start:
            raise ValueError('signal scaler fit end before backtest start is required')
        available = tuple(record.trade_date for record in records)
        if fit_start not in available or fit_end not in available:
            raise ValueError('signal scaler fit window is not fully covered')
        module_name = scaler_spec['module']
        if not isinstance(module_name, str) or ':' not in module_name:
            raise ValueError('signal scaler module must be explicit')
        module, name = module_name.split(':', 1)
        scaler_type = getattr(import_module(module), name)
        selected_fields = names(scaler_spec['fields'], 'signal scaler fields')
        training = []
        for record in records:
            if fit_start <= record.trade_date <= fit_end:
                for values in record.frame.fields.values():
                    training.append([values[field] for field in selected_fields])
        if not training:
            raise ValueError('signal scaler fit window is not fully covered')
        scaler = scaler_type(**dict(scaler_spec.get('params', {})))
        try:
            scaler.fit(training)
            statistics = scaler.statistics()
            transformed = []
            for record in records:
                frames = projection(record, selected_fields)
                values = []
                locations = []
                for symbol, fields in frames.fields.items():
                    values.append([fields[field] for field in selected_fields])
                    locations.append((symbol, fields))
                for symbol, rows in frames.history.items():
                    for row in rows:
                        values.append([row.fields[field] for field in selected_fields])
                        locations.append((symbol, row.fields))
                output = iter(scaler.transform(values))
                fields = {}
                for symbol, original in locations[:len(frames.fields)]:
                    result = next(output)
                    fields[symbol] = {field: float(result[index]) for index, field in enumerate(selected_fields)}
                history = {}
                offset = len(frames.fields)
                for symbol, rows in frames.history.items():
                    history[symbol] = []
                    for row in rows:
                        result = next(output)
                        history[symbol].append(HistoryBar(
                            row.at, {field: float(result[index]) for index, field in enumerate(selected_fields)}))
                    history[symbol] = tuple(history[symbol])
                transformed.append(replace(frames, fields=fields, history=history))
            transformed = Adapter.validate(tuple(transformed), fields=selected_fields)
        except Exception as error:
            raise ValueError(f'signal scaler transform: {error}') from error
        records = merge(records, transformed, selected_fields)
        serial_statistics = {
            key: value.tolist() if hasattr(value, 'tolist') else value
            for key, value in statistics.items()
        }
        provenance['scaler'] = {
            'module': module_name, 'fields': selected_fields,
            'fit_start': fit_start.isoformat(), 'fit_end': fit_end.isoformat(),
            'statistics': serial_statistics,
            'statistics_hash': canonical_hash(serial_statistics),
        }
    return tuple(records), provenance
