"""Data plugins used by the kernel boundary."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal
from bisect import bisect_left, bisect_right
from numbers import Real
from types import MappingProxyType
from zoneinfo import ZoneInfo

import re

import numpy as np
from core.calculation import AllocationLimits
from protocol import Filter, HistoryResult, RegistrationRecord


_MARKET_OPS = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "between"}
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _dt_us(dt: datetime) -> int:
    delta = dt.astimezone(timezone.utc) - _EPOCH_UTC
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _ffill_matrix(values: np.ndarray, valid: np.ndarray) -> np.ndarray:
    """Most recent valid observation at or before each column."""
    n, t = valid.shape
    out = np.full((n, t), np.nan, dtype=np.float64)
    if t == 0:
        return out
    idx = np.where(valid, np.arange(t, dtype=np.int32)[None, :], -1)
    np.maximum.accumulate(idx, axis=1, out=idx)
    has = idx >= 0
    rows = np.broadcast_to(np.arange(n, dtype=np.int32)[:, None], (n, t))
    out[has] = values[rows[has], idx[has]]
    return out


def _ffill_shifted_matrix(values: np.ndarray, valid: np.ndarray) -> np.ndarray:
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


def _eval_numeric_matrix(values: np.ndarray, condition: Mapping) -> np.ndarray:
    """Vectorized numeric predicate on a float64 (N, T) matrix; non-finite -> False."""
    op, expected = condition["op"], condition["value"]
    finite = np.isfinite(values)
    if op == "in":
        targets = np.asarray([float(v) for v in expected], dtype=np.float64)
        return finite & np.isin(values, targets)
    if op == "between":
        low, high = float(expected[0]), float(expected[1])
        return finite & (values >= low) & (values <= high)
    exp = float(expected)
    if op == "eq":
        return finite & (values == exp)
    if op == "ne":
        return finite & (values != exp)
    if op == "gt":
        return finite & (values > exp)
    if op == "gte":
        return finite & (values >= exp)
    if op == "lt":
        return finite & (values < exp)
    if op == "lte":
        return finite & (values <= exp)
    raise ValueError("unsupported market filter operator")


def _known_at(value):
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        try:
            result = datetime.fromisoformat(value)
        except ValueError as error:
            raise ValueError("market known_at must include date and time") from error
    else:
        raise ValueError("market known_at must be an explicit timestamp")
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("market known_at must include a timezone")
    return result


def _effective(value):
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is not None and value.utcoffset() is None:
            raise ValueError("market effective date is invalid")
        return value.date()
    if isinstance(value, str):
        try:
            if len(value) == 10:
                return date.fromisoformat(value)
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                raise ValueError
            return parsed.date()
        except ValueError:
            pass
    raise ValueError("market effective date is invalid")


def _fact_lookup(fields, fact_rows):
    index = {}
    dates = {}
    seen = set()
    for field, spec in fields.items():
        if spec.get("source") != "facts":
            continue
        for row in fact_rows.get(field, ()):
            if not isinstance(row, Mapping):
                raise ValueError("market fact row is invalid")
            try:
                code = row[spec["code"]]
                if not isinstance(code, str) or not code:
                    raise ValueError("market fact code is invalid")
                effective = _effective(row[spec["effective"]])
                known = _known_at(row[spec["known"]])
                value = row[spec["column"]]
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"market fact columns are invalid: {field}") from error
            key = (field, code)
            records = index.setdefault(key, [])
            full_identity = (field, code, effective, known)
            if full_identity in seen:
                raise ValueError(f"duplicate market fact identity: {field}, {code}")
            seen.add(full_identity)
            records.append((effective, known, value))
    for key, records in index.items():
        records.sort(key=lambda item: (item[0], item[1]))
        dates[key] = tuple(item[0] for item in records)

    def lookup(field, code, day, cutoff):
        key = (field, code)
        records = index.get(key, ())
        position = bisect_right(dates.get(key, ()), day) - 1
        while position >= 0:
            effective, known, value = records[position]
            if known <= cutoff:
                return value
            position -= 1
        return None

    return lookup


def _market_value(value, kind):
    if kind == "number":
        if type(value) not in (int, float, Decimal) or not np.isfinite(float(value)):
            raise ValueError("market filter requires a finite number")
    elif kind == "string":
        if not isinstance(value, str):
            raise ValueError("market filter requires a string")
    elif kind == "boolean":
        if type(value) is not bool:
            raise ValueError("market filter requires a boolean")
    elif kind == "date":
        _effective(value)
    else:
        raise ValueError("unsupported market field type")
    return value


def _matches(actual, condition, kind):
    op, expected = condition["op"], condition["value"]
    actual = _market_value(actual, kind)
    if op == "in":
        values = tuple(_market_value(value, kind) for value in expected)
        return actual in values
    if op == "between":
        low, high = (_market_value(value, kind) for value in expected)
        if low > high:
            raise ValueError("market between bounds must be ordered")
        return low <= actual <= high
    expected = _market_value(expected, kind)
    return {
        "eq": lambda: actual == expected,
        "ne": lambda: actual != expected,
        "gt": lambda: actual > expected,
        "gte": lambda: actual >= expected,
        "lt": lambda: actual < expected,
        "lte": lambda: actual <= expected,
    }[op]()


def _paint_bitemporal_mask(records_by_row, n_rows, days_list, cutoffs_list,
                           mask, condition, kind):
    """Apply one bitemporal filter onto boolean (N, D) ``mask`` in-place.

    Because both ``days_list`` and ``cutoffs_list`` are strictly increasing,
    a record ``(eff_ord, knw_us, value)`` becomes visible at the exact session
    ``t_vis = max(bisect_left(days_list, eff_ord), bisect_left(cutoffs_list, knw_us))``.
    Scanning each symbol's records sorted ascending by ``(eff_ord, knw_us)`` from
    the back paints every winning interval in O(R log D) without per-day scans.
    """
    d_len = len(days_list)
    active_rows = np.flatnonzero(mask.any(axis=1))
    if not active_rows.size:
        return
    for row_i in active_rows.tolist():
        recs = records_by_row.get(row_i)
        if not recs:
            mask[row_i, :] = False
            continue
        cond_ok = np.zeros(d_len, dtype=bool)
        end = d_len
        for idx in range(len(recs) - 1, -1, -1):
            eff_ord, knw_us, value = recs[idx]
            s = bisect_left(days_list, eff_ord)
            if s < end:
                k = bisect_left(cutoffs_list, knw_us)
                if k > s:
                    s = k
            if s < end:
                if value is not None and mask[row_i, s:end].any():
                    if _matches(value, condition, kind):
                        cond_ok[s:end] = True
                end = s
                if end == 0:
                    break
        mask[row_i] &= cond_ok


def _resolve_eligible(market, registry, days, symbols, daily_values,
                      membership_rows, fact_rows=None, *, columnar_daily=None):
    """Resolve daily close and opening eligibility using only known evidence.

    Unifies index membership, daily fields, and bitemporal facts onto one
    vectorized interval-paint mask over (N_symbols, N_days), replacing the
    former O(D * M + D * N * C) Python loops with exact bitemporal equivalence.
    """
    from protocol import _market_selection

    selection = _market_selection(market)
    if selection["scope"] != registry.get("scope"):
        raise ValueError("market scope is not registered")
    fields = registry.get("fields")
    members = registry.get("members")
    if not isinstance(fields, Mapping):
        raise ValueError("market fields are not registered")
    if not isinstance(members, Mapping):
        members = {}
    timezone_name = registry.get("timezone")
    try:
        zone = ZoneInfo(timezone_name)
        opening_time = time.fromisoformat(registry["session_open"])
        closing_time = time.fromisoformat(registry["session_close"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("market session calendar readiness is missing") from error
    days = tuple(days)
    symbols = tuple(symbols)
    if not days or not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("market resolution requires ordered days and unique symbols")
    code_column = members.get("code")
    index_column = members.get("index")
    effective_column = members.get("effective")
    known_column = members.get("known")
    included_column = members.get("included")
    codes = selection.get("codes")
    symbols_set = set(symbols)
    if codes is not None and not set(codes) <= symbols_set:
        raise ValueError("market codes are outside available source data")
    index = selection.get("index")
    if index is not None and not (code_column and effective_column
            and known_column and included_column):
        raise ValueError("market membership data is missing")
    if index is not None and not index_column:
        raise ValueError("index membership data is missing")
    membership_rows = tuple(membership_rows or ())
    if index is not None and not any(row.get(index_column) == index for row in membership_rows):
        raise ValueError("market membership data is missing")
    fact_rows = fact_rows or {}

    conditions = selection.get("filters", ())
    for condition in conditions:
        spec = fields.get(condition["field"])
        if not isinstance(spec, Mapping) or spec.get("source") not in {"daily", "facts"}:
            raise ValueError(f"market filter field is not registered: {condition['field']}")
        if condition["op"] not in _MARKET_OPS:
            raise ValueError("unsupported market filter operator")
        kind = spec.get("type")
        expected = condition["value"]
        if condition["op"] in {"in", "between"}:
            values = tuple(_market_value(value, kind) for value in expected)
            if condition["op"] == "between":
                low, high = values
                if kind == "date":
                    low, high = _effective(low), _effective(high)
                if low > high:
                    raise ValueError("market between bounds must be ordered")
        else:
            _market_value(expected, kind)
        if spec["source"] == "facts" and not all(spec.get(key) for key in
                ("code", "column", "effective", "known")):
            raise ValueError("market fact field needs code, value, effective and known columns")

    # Validate fact rows (including duplicate identity check) up front for all
    # declared fact fields present in fact_rows, matching Adapter.facts semantics.
    fact_by_field_code = {}
    fact_seen = set()
    for field_name, spec in fields.items():
        if spec.get("source") != "facts":
            continue
        for row in fact_rows.get(field_name, ()):
            if not isinstance(row, Mapping):
                raise ValueError("market fact row is invalid")
            try:
                code = row[spec["code"]]
                if not isinstance(code, str) or not code:
                    raise ValueError("market fact code is invalid")
                eff = _effective(row[spec["effective"]])
                knw = _known_at(row[spec["known"]])
                val = row[spec["column"]]
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"market fact columns are invalid: {field_name}") from error
            full_id = (field_name, code, eff, knw)
            if full_id in fact_seen:
                raise ValueError(f"duplicate market fact identity: {field_name}, {code}")
            fact_seen.add(full_id)
            fact_by_field_code.setdefault((field_name, code), []).append(
                (eff.toordinal(), _dt_us(knw), val))

    # Validate dict-backed daily_values when provided (non-columnar callers).
    daily_by_field_code = {}
    if daily_values:
        for field_name, spec in fields.items():
            if spec.get("source") != "daily":
                continue
            column = spec.get("column")
            for observed_day, rows in daily_values.items():
                eff_ord = observed_day.toordinal()
                for code, values in rows.items():
                    cell = values.get(column)
                    if cell is not None:
                        if not isinstance(cell, Mapping) or "value" not in cell or "known_at" not in cell:
                            raise ValueError(f"market daily field needs value and known_at: {field_name}")
                        daily_by_field_code.setdefault((field_name, code), []).append(
                            (eff_ord, _dt_us(_known_at(cell["known_at"])), cell["value"]))

    ordered = codes if codes is not None else symbols
    pattern = registry.get("code_pattern")
    static_members = set(ordered)
    if pattern is not None:
        static_members = {code for code in static_members if re.fullmatch(pattern, code)}
    active_ordered = tuple(code for code in ordered if code in static_members)

    if index is None and not conditions:
        return {day: active_ordered for day in days}, {day: active_ordered for day in days}

    n_active = len(active_ordered)
    d_len = len(days)
    sym_to_row = {code: i for i, code in enumerate(active_ordered)}
    days_list = [day.toordinal() for day in days]
    close_dts = [datetime.combine(day, closing_time, zone) for day in days]
    open_dts = [datetime.combine(day, opening_time, zone) for day in days]
    close_us = [_dt_us(dt) for dt in close_dts]
    open_us = [_dt_us(dt) for dt in open_dts]

    if index is not None:
        # Group membership records by code across all dataset symbols (checking
        # coverage across `symbols`, while only painting rows in `active_ordered`).
        mem_by_code = {}
        for row in membership_rows:
            if row.get(index_column) != index:
                continue
            code = row.get(code_column)
            eff = _effective(row.get(effective_column))
            knw = _known_at(row.get(known_column))
            if code not in symbols_set:
                continue
            mem_by_code.setdefault(code, []).append(
                (eff.toordinal(), _dt_us(knw), row.get(included_column)))

        def paint_membership(cutoffs_list, cutoffs_dt):
            mask = np.zeros((n_active, d_len), dtype=bool)
            any_seen = np.zeros(d_len, dtype=bool)
            for code, recs in mem_by_code.items():
                recs.sort(key=lambda item: (item[0], item[1]))
                row_i = sym_to_row.get(code, -1)
                end = d_len
                for idx in range(len(recs) - 1, -1, -1):
                    eff_ord, knw_us, included = recs[idx]
                    s = bisect_left(days_list, eff_ord)
                    if s < end:
                        k = bisect_left(cutoffs_list, knw_us)
                        if k > s:
                            s = k
                    if s < end:
                        if type(included) is not bool:
                            raise ValueError("market membership included value must be boolean")
                        any_seen[s:end] = True
                        if row_i >= 0 and included:
                            mask[row_i, s:end] = True
                        end = s
                        if end == 0:
                            break
            if not any_seen.all():
                missing_t = int(np.flatnonzero(~any_seen)[0])
                raise ValueError(f"index membership history is missing at {cutoffs_dt[missing_t].isoformat()}")
            return mask

        close_mask = paint_membership(close_us, close_dts)
        open_mask = paint_membership(open_us, open_dts)
    else:
        close_mask = np.ones((n_active, d_len), dtype=bool)
        open_mask = np.ones((n_active, d_len), dtype=bool)

    col_daily = columnar_daily or {}
    sorted_cache = {}

    def _row_records(source_map, field_name):
        cached = sorted_cache.get((id(source_map), field_name))
        if cached is not None:
            return cached
        by_row = {}
        for row_i, code in enumerate(active_ordered):
            recs = source_map.get((field_name, code))
            if recs:
                recs.sort(key=lambda item: (item[0], item[1]))
                by_row[row_i] = recs
        sorted_cache[(id(source_map), field_name)] = by_row
        return by_row

    for condition in conditions:
        field_name = condition["field"]
        spec = fields[field_name]
        kind = spec["type"]
        if spec["source"] == "daily" and field_name in col_daily:
            c_vals, o_vals = col_daily[field_name]
            close_mask &= _eval_numeric_matrix(c_vals, condition)
            open_mask &= _eval_numeric_matrix(o_vals, condition)
            continue
        source_map = daily_by_field_code if spec["source"] == "daily" else fact_by_field_code
        by_row = _row_records(source_map, field_name)
        _paint_bitemporal_mask(by_row, n_active, days_list, close_us, close_mask, condition, kind)
        _paint_bitemporal_mask(by_row, n_active, days_list, open_us, open_mask, condition, kind)

    closing, opening = {}, {}
    for t, day in enumerate(days):
        closing[day] = tuple(active_ordered[i] for i in np.flatnonzero(close_mask[:, t]).tolist())
        opening[day] = tuple(active_ordered[i] for i in np.flatnonzero(open_mask[:, t]).tolist())
    return closing, opening


def _market_table(data, binding, label, *, filters=()):
    from protocol import DataError

    if (not isinstance(binding, Mapping) or not isinstance(binding.get("source"), str)
            or not binding["source"].strip()):
        raise DataError("market_data_invalid", f"market {label} source binding is invalid")
    reference = data.source(binding["source"], "records")
    return reference, data.table(reference, filters=filters)


def _load_columnar_daily_bars(data, dataset_id, columns, symbols_norm, days):
    """Load extra daily bar columns (e.g. isST, tradestatus) directly into (N, T) float64 arrays."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from protocol import normalize_security_id

    manifest = data.manifest(dataset_id)
    bars_ref = manifest["inputs"]["bars"]
    definition = data.definition(bars_ref[5:])
    missing = [col for col in columns if col not in definition.columns]
    if missing:
        raise ValueError(f"daily bar column is not available: {missing[0]}")
    date_is_date = definition.columns["date"] == "DATE"
    start_val = days[0] if date_is_date else days[0].isoformat()
    end_val = days[-1] if date_is_date else days[-1].isoformat()
    aliases = sorted({alias for code in symbols_norm for alias in (code, code.split(".")[-1])})
    table = data.table(
        bars_ref,
        columns=["code", "date", *columns],
        filters=(Filter("code", "in", aliases), Filter("date", "ge", start_val), Filter("date", "le", end_val)),
    )
    n_syms, n_days = len(symbols_norm), len(days)
    matrices = {col: np.full((n_syms, n_days), np.nan, dtype=np.float64) for col in columns}
    if table.num_rows == 0:
        return bars_ref, matrices
    sym_map = {code: idx for idx, code in enumerate(symbols_norm)}
    code_dict = table.column("code").combine_chunks().dictionary_encode()
    mapped = np.full(len(code_dict.dictionary), -1, dtype=np.int32)
    for idx, raw_code in enumerate(code_dict.dictionary.to_pylist()):
        if raw_code is not None:
            row_i = sym_map.get(normalize_security_id(str(raw_code)))
            if row_i is not None:
                mapped[idx] = row_i
    row_idx = mapped[code_dict.indices.fill_null(0).to_numpy(zero_copy_only=False)]
    date_pa = pa.array([d.isoformat() for d in days], type=pa.string())
    date_col = table.column("date").combine_chunks()
    if not pa.types.is_string(date_col.type):
        date_col = pc.cast(date_col, pa.string())
    col_idx_pa = pc.index_in(date_col, value_set=date_pa)
    col_valid = ~col_idx_pa.is_null().to_numpy(zero_copy_only=False)
    col_idx = col_idx_pa.fill_null(0).to_numpy(zero_copy_only=False)
    keep = (row_idx >= 0) & col_valid
    if keep.any():
        ri, ci = row_idx[keep], col_idx[keep]
        for col in columns:
            arr_col = table.column(col).combine_chunks()
            if pa.types.is_null(arr_col.type):
                continue
            null_mask = arr_col.is_null().to_numpy(zero_copy_only=False)
            f64 = arr_col if pa.types.is_float64(arr_col.type) else pc.cast(arr_col, pa.float64())
            vals = f64.to_numpy(zero_copy_only=False)
            if null_mask.any():
                vals = np.where(null_mask, np.nan, vals)
            matrices[col][ri, ci] = vals[keep]
    return bars_ref, matrices


def _prepare_market(data, query, dataset):
    """Apply a registered market selector to daily strategy inputs."""
    import json
    from dataclasses import replace
    from hashlib import sha256
    from market import HistoryView
    from protocol import DataError, normalize_security_id

    registry = data.registry()
    entries = registry.get("markets")
    if not isinstance(entries, list):
        raise DataError("market_not_registered", "market registry is missing")
    matches = [item for item in entries if isinstance(item, Mapping)
               and item.get("scope") == query.market["scope"]]
    if len(matches) != 1:
        raise DataError("market_not_registered", "market scope must have one registry entry")
    entry = matches[0]
    manifest = data.manifest(query.dataset)
    if (entry.get("dataset_id") != query.dataset
            or entry.get("calendar") != manifest.get("calendar")
            or not isinstance(entry.get("currency"), str) or not entry["currency"].strip()
            or not isinstance(entry.get("execution"), str) or not entry["execution"].strip()):
        raise DataError("market_not_ready", "market dataset, currency, calendar or execution is not ready")
    if entry.get("code_normalizer") not in (None, "normalize_security_id"):
        raise DataError("market_not_ready", "market code normalizer is not registered")
    normalize = normalize_security_id if entry.get("code_normalizer") else lambda value: value

    native_symbols = tuple(dataset.scope.get("symbols", ()))
    if not native_symbols:
        raise DataError("market_data_missing", "market source has no declared securities")
    symbol_map = {}
    for symbol in native_symbols:
        identity = normalize(symbol)
        if identity in symbol_map:
            raise DataError("market_data_invalid", "market source has duplicate security identities")
        symbol_map[identity] = symbol
    days = tuple(record.trade_date for record in dataset.records)
    used_fields = {condition["field"] for condition in query.market.get("filters", ())}
    fields = entry.get("fields", {})
    daily_specs = tuple(
        (name, spec) for name, spec in fields.items()
        if name in used_fields and isinstance(spec, Mapping) and spec.get("source") == "daily"
    )
    source_hashes = {"registry/market": sha256(json.dumps(
        entry, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}

    selection = dict(query.market)
    if selection.get("codes") is not None:
        selection["codes"] = tuple(normalize(code) for code in selection["codes"])
    norm_symbols = tuple(symbol_map)
    pattern = entry.get("code_pattern")
    ordered_norm = selection["codes"] if selection.get("codes") is not None else norm_symbols
    if pattern is not None:
        active_norm = tuple(c for c in ordered_norm if re.fullmatch(pattern, c))
    else:
        active_norm = ordered_norm

    daily = {}
    columnar_daily = {}
    if daily_specs:
        first_fields = dataset.records[0].frame.fields if dataset.records else None
        is_columnar = (
            getattr(first_fields, "_columnar", False)
            and all(spec.get("type") == "number" for _, spec in daily_specs)
            and time.fromisoformat(entry["session_open"]) < time.fromisoformat(entry["session_close"])
        )
        if is_columnar:
            src = first_fields._sources
            sym_idx = first_fields._sym_index
            t_len = len(days)
            missing_cols = sorted({spec["column"] for _, spec in daily_specs if spec["column"] not in src})
            extra_mats = {}
            if missing_cols:
                try:
                    bars_ref, extra_mats = _load_columnar_daily_bars(
                        data, query.dataset, missing_cols, active_norm, days)
                    source_hashes[bars_ref] = data.evidence(bars_ref)
                except (KeyError, TypeError, ValueError) as error:
                    raise DataError("market_data_missing", str(error)) from error
            active_rows = None
            if any(spec["column"] in src for _, spec in daily_specs):
                try:
                    active_rows = np.fromiter(
                        (sym_idx[symbol_map[c]] for c in active_norm),
                        dtype=np.intp, count=len(active_norm),
                    )
                except KeyError:
                    is_columnar = False
            if is_columnar:
                for field_name, spec in daily_specs:
                    col = spec["column"]
                    if col in src:
                        raw_mat = np.asarray(src[col][active_rows, :t_len], dtype=np.float64)
                    else:
                        raw_mat = extra_mats[col]
                    valid = np.isfinite(raw_mat)
                    columnar_daily[field_name] = (
                        _ffill_matrix(raw_mat, valid),
                        _ffill_shifted_matrix(raw_mat, valid),
                    )
        if not columnar_daily:
            tz = ZoneInfo(entry["timezone"])
            close_t = time.fromisoformat(entry["session_close"])
            # Also support reading non-queried daily bar columns (e.g. isST) on raw/non-columnar datasets.
            missing_cols = sorted({
                spec["column"] for _, spec in daily_specs
                if dataset.records and any(spec["column"] not in values for values in dataset.records[0].frame.fields.values())
            })
            extra_mats = {}
            if missing_cols:
                try:
                    bars_ref, extra_mats = _load_columnar_daily_bars(
                        data, query.dataset, missing_cols, norm_symbols, days)
                    source_hashes[bars_ref] = data.evidence(bars_ref)
                except (KeyError, TypeError, ValueError):
                    extra_mats = {}
            norm_pos = {c: i for i, c in enumerate(norm_symbols)}
            for t, record in enumerate(dataset.records):
                known_iso = datetime.combine(record.trade_date, close_t, tz).isoformat()
                day_map = {}
                for symbol, values in record.frame.fields.items():
                    code = normalize(symbol)
                    row_cells = {}
                    for _, spec in daily_specs:
                        col = spec["column"]
                        if col in values:
                            val = values.get(col)
                        elif col in extra_mats and code in norm_pos:
                            raw_v = float(extra_mats[col][norm_pos[code], t])
                            val = raw_v if np.isfinite(raw_v) else None
                        else:
                            val = None
                        row_cells[col] = {"value": val, "known_at": known_iso}
                    day_map[code] = row_cells
                daily[record.trade_date] = day_map

    def read_rows(binding, label, *, filters=()):
        reference, table = _market_table(data, binding, label, filters=filters)
        source_hashes[reference] = data.evidence(reference)
        return tuple(table.to_pylist())

    member_binding = entry.get("members") if query.market.get("index") is not None else None
    member_filters = ()
    if member_binding is not None and isinstance(member_binding, Mapping) and member_binding.get("index"):
        member_filters = (Filter(member_binding["index"], "eq", query.market["index"]),)
    membership = () if member_binding is None else read_rows(member_binding, "membership", filters=member_filters)
    if membership and entry.get("code_normalizer"):
        for row in membership:
            if member_binding.get("code") not in row:
                raise DataError("market_data_invalid", "market membership code column is missing")
            row[member_binding["code"]] = normalize(str(row[member_binding["code"]]))
    facts = {}
    for field_name, spec in fields.items():
        if field_name not in used_fields:
            continue
        if isinstance(spec, Mapping) and spec.get("source") == "facts":
            facts[field_name] = read_rows(spec.get("binding"), field_name)
            if entry.get("code_normalizer"):
                for row in facts[field_name]:
                    row[spec["code"]] = normalize(str(row[spec["code"]]))
    try:
        selected, opening = Adapter.eligible(
            selection, {**entry, "members": member_binding}, days,
            norm_symbols, daily, membership, facts,
            columnar_daily=columnar_daily or None,
        )
        normalized_codes = query.market.get("codes")
        if normalized_codes is not None:
            requested = tuple(normalize(code) for code in normalized_codes)
            if any(code not in symbol_map for code in requested):
                raise ValueError("market codes are outside available source data")
        if query.market.get("index") is not None and not membership:
            raise ValueError("index membership data is missing")
    except (KeyError, TypeError, ValueError) as error:
        raise DataError("market_data_missing", str(error)) from error

    records = []
    counts = {}
    current_cache = {}
    opening_cache = {}
    for record in dataset.records:
        sel_codes = selected[record.trade_date]
        current = current_cache.get(sel_codes)
        if current is None:
            current = tuple(symbol_map[code] for code in sel_codes)
            current_cache[sel_codes] = current
        open_codes = opening[record.trade_date]
        opening_symbols = opening_cache.get(open_codes)
        if opening_symbols is None:
            opening_symbols = tuple(symbol_map[code] for code in open_codes)
            opening_cache[open_codes] = opening_symbols
        src_fields = record.frame.fields
        src_history = record.frame.history
        if hasattr(src_fields, "subset") and hasattr(src_history, "subset"):
            fields = src_fields.subset(current)
            history_view = src_history.subset(current)
        else:
            fields = (src_fields.subset(current) if hasattr(src_fields, "subset")
                      else {symbol: src_fields[symbol] for symbol in current})
            history_keys = set(src_history)
            missing = [symbol for symbol in fields if symbol not in history_keys]
            if missing:
                raise KeyError(missing[0])
            history_view = HistoryView(fields, src_history.__getitem__)
        frame = replace(
            record.frame,
            fields=fields,
            history=history_view,
        )
        records.append(replace(record, frame=frame, opening_eligible=opening_symbols))
        counts[record.trade_date.isoformat()] = len(current)
    resolved = {
        "selection": {key: list(value) if isinstance(value, tuple) else
                      [dict(item) for item in value] if key == "filters" else value
                      for key, value in query.market.items()},
        "currency": entry["currency"], "calendar": entry["calendar"],
        "execution": entry["execution"], "eligible_counts": counts,
        "source_hashes": source_hashes,
    }
    return replace(dataset, records=tuple(records),
                   scope={**dict(dataset.scope), "market": resolved},
                   provenance={**dict(dataset.provenance), "market": resolved})


class Scaler:
    """Fit column statistics on rows and reuse them for later rows."""

    def __init__(
        self,
        method: str = "standard",
        *,
        feature_range: tuple[float, float] = (0.0, 1.0),
        quantile_range: tuple[float, float] = (25.0, 75.0),
    ) -> None:
        if method not in {"standard", "minmax", "robust"}:
            raise ValueError("method must be standard, minmax, or robust")
        self.method = method
        self.feature_range = self._validate_range(feature_range, "feature_range")
        self.quantile_range = self._validate_range(quantile_range, "quantile_range")
        if not 0 <= self.quantile_range[0] < self.quantile_range[1] <= 100:
            raise ValueError("quantile_range must be increasing within 0 and 100")
        self.center_ = None
        self.scale_ = None
        self.n_features_in_ = None

    @staticmethod
    def _validate_range(value: tuple[float, float], name: str) -> tuple[float, float]:
        if len(value) != 2:
            raise ValueError(f"{name} must contain two values")
        low, high = (float(item) for item in value)
        try:
            with np.errstate(over="raise", invalid="raise", divide="raise"):
                width = high - low
        except FloatingPointError as error:
            raise ValueError(f"{name} width must be finite") from error
        if not np.isfinite([low, high, width]).all() or low >= high:
            raise ValueError(f"{name} must be finite and increasing")
        return low, high

    @staticmethod
    def _matrix(values) -> np.ndarray:
        try:
            raw = np.asarray(values, dtype=object)
        except (TypeError, ValueError) as error:
            raise ValueError("values must be a two-dimensional numeric matrix") from error
        if raw.ndim != 2 or raw.shape[0] == 0 or raw.shape[1] == 0:
            raise ValueError("values must be a non-empty two-dimensional matrix")
        if any(isinstance(value, (bool, np.bool_)) or not isinstance(value, Real) for value in raw.flat):
            raise ValueError("values must contain only real numbers")
        try:
            matrix = raw.astype(float, copy=False)
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError("values must contain only real numbers") from error
        if not np.isfinite(matrix).all():
            raise ValueError("values must contain only finite numbers")
        return matrix

    def fit(self, values) -> "Scaler":
        matrix = self._matrix(values)
        try:
            with np.errstate(over="raise", invalid="raise", divide="raise"):
                if self.method == "standard":
                    center = matrix.mean(axis=0)
                    scale = matrix.std(axis=0, ddof=0)
                elif self.method == "minmax":
                    center = matrix.min(axis=0)
                    scale = matrix.max(axis=0) - center
                else:
                    low, high = self.quantile_range
                    center = np.median(matrix, axis=0)
                    scale = np.percentile(matrix, high, axis=0) - np.percentile(matrix, low, axis=0)
                if not np.isfinite(center).all() or not np.isfinite(scale).all():
                    raise ValueError("fit statistics are not finite")
                scale = np.where(scale == 0, 1.0, scale)
        except FloatingPointError as error:
            raise ValueError("fit statistics are not finite") from error
        self.center_ = center
        self.scale_ = scale
        self.n_features_in_ = matrix.shape[1]
        return self

    def transform(self, values) -> np.ndarray:
        if self.center_ is None or self.scale_ is None:
            raise ValueError("scaler is not fitted")
        matrix = self._matrix(values)
        if matrix.shape[1] != self.n_features_in_:
            raise ValueError("values have a different number of features")
        try:
            with np.errstate(over="raise", invalid="raise", divide="raise"):
                result = (matrix - self.center_) / self.scale_
                if self.method == "minmax":
                    low, high = self.feature_range
                    result = result * (high - low) + low
                if not np.isfinite(result).all():
                    raise ValueError("transform result is not finite")
        except FloatingPointError as error:
            raise ValueError("transform result is not finite") from error
        return result

    def statistics(self):
        if self.center_ is None or self.scale_ is None:
            raise ValueError("scaler is not fitted")
        return {"center": self.center_.copy(), "scale": self.scale_.copy()}


class Adapter:
    """Pure validation and calendar/basis adaptation for normalized market frames.

    ``adjust`` requires each factor to carry explicit ``factor``, ``direction``,
    ``anchor``, ``as_of`` and ``split_only`` evidence. Prices are multiplied
    and volume is divided only by a proven split-only factor. Cash dividends
    and supplier total-adjustment factors are never used for volume.
    """

    @classmethod
    def candidates(cls, data, market, dataset_id, start, end):
        from protocol import normalize_security_id
        registry = data.registry()
        entries = registry.get("markets")
        matches = [item for item in entries or () if isinstance(item, Mapping)
                   and item.get("scope") == market["scope"]]
        if len(matches) != 1 or matches[0].get("dataset_id") != dataset_id:
            raise ValueError("market scope is not registered for this dataset")
        entry = matches[0]
        binding = entry.get("members")
        codes = market.get("codes")
        index = market.get("index")
        normalize = (normalize_security_id if entry.get("code_normalizer")
                     == "normalize_security_id" else lambda value: value)
        pattern = entry.get("code_pattern")
        if pattern is None and codes is None and index is None:
            raise ValueError("market code pattern is missing")
        if codes is not None and pattern is not None and any(
                not re.fullmatch(pattern, normalize(code)) for code in codes):
            raise ValueError("requested codes are outside the registered market")
        if index is None:
            if codes is not None:
                return tuple(codes)
            symbols = data.manifest(dataset_id)["scope"]["symbols"]
            return tuple(code for code in symbols if re.fullmatch(pattern, normalize(code)))
        if not isinstance(binding, Mapping):
            raise ValueError("market membership data is missing")
        code_key, index_key = binding.get("code"), binding.get("index")
        included_key = binding.get("included")
        mem_filters = []
        if index_key:
            mem_filters.append(Filter(index_key, "eq", index))
        if included_key:
            mem_filters.append(Filter(included_key, "eq", True))
        _, table = _market_table(data, binding, "membership", filters=tuple(mem_filters))
        rows = table.to_pylist()
        zone = ZoneInfo(entry["timezone"])
        index_codes = []
        seen_ids = set()
        for row in rows:
            if not isinstance(row, Mapping) or not isinstance(row.get(code_key), str):
                raise ValueError("market membership code is invalid")
            if row.get(included_key) is not True:
                continue
            code = row[code_key]
            norm_code = normalize(code)
            if pattern is not None and not re.fullmatch(pattern, norm_code):
                continue
            try:
                if _effective(row.get(binding.get("effective"))) > end:
                    continue
                if _known_at(row.get(binding.get("known"))).astimezone(zone).date() > end:
                    continue
            except (TypeError, ValueError):
                raise ValueError("market membership effective/known dates are invalid")
            if row.get(index_key) == index and norm_code not in seen_ids:
                seen_ids.add(norm_code)
                index_codes.append(code)
        if codes is not None:
            base = list(codes)
            allowed_by_id = {normalize(code): code for code in index_codes}
            return tuple(allowed_by_id[normalize(code)] for code in base
                         if normalize(code) in allowed_by_id)
        return tuple(index_codes)

    @classmethod
    def eligible(cls, market, registry, days, symbols, daily_values,
                 membership_rows, fact_rows=None, *, columnar_daily=None):
        return _resolve_eligible(market, registry, days, symbols, daily_values,
                                 membership_rows, fact_rows,
                                 columnar_daily=columnar_daily)

    @staticmethod
    def facts(fields, fact_rows):
        return _fact_lookup(fields, fact_rows)

    @classmethod
    def market(cls, data, query, dataset):
        return _prepare_market(data, query, dataset)

    @classmethod
    def validate(cls, frames, *, symbols=None, fields=None, missing="reject"):
        from protocol import MarketFrame

        frames = tuple(frames)
        if not frames or any(not isinstance(frame, MarketFrame) for frame in frames):
            raise ValueError("frames must be a non-empty MarketFrame sequence")
        if missing not in {"reject", "allow"}:
            raise ValueError("missing must be reject or allow")
        expected_symbols = tuple(frames[0].fields) if symbols is None else tuple(symbols)
        if not expected_symbols or len(set(expected_symbols)) != len(expected_symbols):
            raise ValueError("symbols must be an ordered unique nonempty tuple")
        required_fields = None if fields is None else tuple(fields)
        if required_fields is not None and len(set(required_fields)) != len(required_fields):
            raise ValueError("fields must be unique")

        def check_values(values, expected, label, *, exact):
            actual = tuple(values)
            if exact and actual != tuple(expected):
                raise ValueError(f"{label} fields do not match required fields")
            for field, value in values.items():
                if isinstance(value, (bool, np.bool_)):
                    raise ValueError(f"boolean market value: {label}.{field}")
                try:
                    finite = np.isfinite(float(value))
                except (TypeError, ValueError, OverflowError):
                    finite = False
                if not finite:
                    raise ValueError(f"non-finite market value: {label}.{field}")
            if missing == "reject" and any(field not in values for field in expected):
                raise ValueError(f"{label} is missing a required field")

        previous = None
        for frame in frames:
            if previous is not None and frame.at <= previous:
                raise ValueError("frames must be ordered by unique timestamp")
            previous = frame.at
            actual_symbols = tuple(frame.fields)
            if missing == "reject" and actual_symbols != expected_symbols:
                raise ValueError("frame symbol identity/order changed")
            if missing == "allow":
                if any(symbol not in expected_symbols for symbol in actual_symbols):
                    raise ValueError("frame contains an undeclared symbol")
                if tuple(symbol for symbol in expected_symbols if symbol in actual_symbols) != actual_symbols:
                    raise ValueError("frame symbol order changed")
            for symbol in actual_symbols:
                values = frame.fields[symbol]
                check_fields = tuple(values) if required_fields is None else required_fields
                check_values(values, check_fields, symbol,
                             exact=missing == "reject" or required_fields is None)
                rows = frame.history.get(symbol, ())
                previous_row = None
                for row in rows:
                    if previous_row is not None and row.at <= previous_row:
                        raise ValueError(f"history timestamps must be strictly increasing: {symbol}")
                    if row.at > frame.at:
                        raise ValueError(f"future history row: {symbol}")
                    previous_row = row.at
                    row_fields = check_fields if required_fields is not None else tuple(values)
                    check_values(row.fields, row_fields, f"{symbol} history",
                                 exact=missing == "reject" or required_fields is None)
            extra_history = set(frame.history) - set(actual_symbols)
            if extra_history:
                raise ValueError("history contains an undeclared symbol")
        return frames

    @staticmethod
    def _factor(value, symbol, anchor, as_of, timestamp):
        from datetime import date, datetime, time

        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError(f"adjustment timestamp must be timezone-aware: {symbol}")

        def stamp(item, timezone):
            if isinstance(item, datetime):
                if item.tzinfo is None or item.utcoffset() is None:
                    raise ValueError("adjustment datetime must be timezone-aware")
                return item
            if isinstance(item, date):
                return datetime.combine(item, time.min, tzinfo=timezone)
            raise ValueError("adjustment dates must be date or datetime")

        if (not isinstance(value, Mapping) or value.get("split_only") is not True
                or value.get("direction") != "raw_to_target"
                or value.get("anchor") != anchor or "as_of" not in value
                or "effective_at" not in value or "known_at" not in value
                or "factor" not in value):
            raise ValueError(f"explicit split-only adjustment evidence required: {symbol}")
        try:
            timezone = timestamp.tzinfo
            effective_at = stamp(value["effective_at"], timezone)
            known_at = stamp(value["known_at"], timezone)
            point_at = stamp(timestamp, timezone)
            cutoff = stamp(as_of, timezone)
            factor_as_of = stamp(value["as_of"], timezone)
        except ValueError as error:
            raise ValueError(f"invalid adjustment dates: {symbol}") from error
        if factor_as_of != cutoff:
            raise ValueError(f"adjustment as_of mismatch: {symbol}")
        if effective_at > point_at or known_at > point_at or known_at > cutoff:
            raise ValueError(f"future adjustment evidence: {symbol}")
        try:
            factor = float(value["factor"])
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError(f"invalid adjustment factor: {symbol}") from error
        if not np.isfinite(factor) or factor <= 0:
            raise ValueError(f"invalid adjustment factor: {symbol}")
        return factor

    @classmethod
    def align(cls, frames, calendar, *, symbols=None, fields=None, missing="reject"):
        frames = cls.validate(frames, symbols=symbols, fields=fields, missing=missing)
        calendar = tuple(calendar)
        if not calendar or tuple(sorted(set(calendar))) != calendar:
            raise ValueError("calendar must be ordered and unique")
        by_time = {frame.at: frame for frame in frames}
        absent = [at for at in calendar if at not in by_time]
        if absent and missing == "reject":
            raise ValueError(f"calendar observations missing: {absent[0]}")
        if missing == "allow":
            return tuple(by_time.get(at) for at in calendar)
        return tuple(by_time[at] for at in calendar)

    @classmethod
    def adjust(cls, frames, *, basis, as_of, factors, anchor="back", volume_field="volume"):
        from dataclasses import replace
        from datetime import date
        from protocol import HistoryBar

        if basis == "adjusted":
            raise ValueError("total adjusted basis is not implemented")
        if basis not in {"raw", "split-adjusted"}:
            raise ValueError("unsupported price basis")
        if anchor not in {"fore", "back"}:
            raise ValueError("anchor must be fore or back")
        if not isinstance(as_of, date) or not hasattr(factors, "items"):
            raise ValueError("explicit as_of and factors are required")
        frames = cls.validate(frames, missing="allow")
        from datetime import datetime, time

        def cutoff_for(frame):
            if isinstance(as_of, datetime):
                if as_of.tzinfo is None or as_of.utcoffset() is None:
                    raise ValueError("as_of must be timezone-aware")
                return as_of
            return datetime.combine(as_of, time.min, tzinfo=frame.at.tzinfo)

        for frame in frames:
            if frame.context.get("price_basis") != "raw":
                raise ValueError("adjust requires an explicit raw price_basis")
            cutoff = cutoff_for(frame)
            if frame.at > cutoff or any(row.at > cutoff for rows in frame.history.values() for row in rows):
                raise ValueError("frame or history is later than as_of")
        if basis == "raw":
            return tuple(
                replace(
                    frame,
                    context={
                        **frame.context,
                        "price_basis": basis,
                        "as_of": as_of.isoformat(),
                        "adjustment_anchor": anchor,
                        "adjustment_direction": "raw_to_target",
                    },
                )
                for frame in frames
            )
        output = []
        for frame in frames:
            fields = {}
            for symbol, values in frame.fields.items():
                if (symbol, frame.at) not in factors:
                    raise ValueError(f"missing adjustment factor: {symbol}")
                factor = cls._factor(factors[(symbol, frame.at)], symbol, anchor, as_of, frame.at)
                try:
                    with np.errstate(over="raise", invalid="raise", divide="raise"):
                        adjusted = dict(values)
                        for field, value in values.items():
                            if value is None:
                                continue
                            if field == volume_field:
                                adjusted[field] = float(value) / factor
                            elif field in {"open", "high", "low", "close", "price"}:
                                adjusted[field] = float(value) * factor
                            if field in {volume_field, "open", "high", "low", "close", "price"} and not np.isfinite(adjusted[field]):
                                raise ValueError(f"adjusted value is not finite: {symbol}")
                except FloatingPointError as error:
                    raise ValueError(f"adjusted value is not finite: {symbol}") from error
                fields[symbol] = adjusted
            history = {}
            for symbol, rows in frame.history.items():
                adjusted_rows = []
                for row in rows:
                    if (symbol, row.at) not in factors:
                        raise ValueError(f"missing adjustment factor: {symbol}")
                    factor = cls._factor(factors[(symbol, row.at)], symbol, anchor, as_of, row.at)
                    try:
                        with np.errstate(over="raise", invalid="raise", divide="raise"):
                            values = dict(row.fields)
                            for field, value in row.fields.items():
                                if value is None:
                                    continue
                                if field == volume_field:
                                    values[field] = float(value) / factor
                                elif field in {"open", "high", "low", "close", "price"}:
                                    values[field] = float(value) * factor
                                if field in {volume_field, "open", "high", "low", "close", "price"} and not np.isfinite(values[field]):
                                    raise ValueError(f"adjusted history value is not finite: {symbol}")
                    except FloatingPointError as error:
                        raise ValueError(f"adjusted history value is not finite: {symbol}") from error
                    adjusted_rows.append(HistoryBar(row.at, values))
                history[symbol] = tuple(adjusted_rows)
            context = {
                **frame.context,
                "price_basis": basis,
                "as_of": as_of.isoformat(),
                "adjustment_anchor": anchor,
                "adjustment_direction": "raw_to_target",
            }
            output.append(replace(frame, fields=fields, context=context, history=history))
        return tuple(output)


DELISTING_HAIRCUT = Decimal(0)


def _delisting_haircut(value):
    """Fraction of the last observed mark recovered at delisting; zero writes off."""
    if value is None:
        return DELISTING_HAIRCUT
    try:
        haircut = Decimal(str(value))
    except (ArithmeticError, TypeError, ValueError) as error:
        raise ValueError("delisting_haircut must be a finite fraction") from error
    if not haircut.is_finite() or not Decimal(0) <= haircut <= Decimal(1):
        raise ValueError("delisting_haircut must be within [0, 1]")
    return haircut


def _delisting_dates(value):
    """Recorded delisting dates keyed by dataset identity; absence is not a suspension."""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError("delistings must be a mapping of identity to date")
    dates = {}
    for symbol, day in value.items():
        if not isinstance(symbol, str) or not symbol:
            raise ValueError("delisting identity must be a non-empty string")
        if isinstance(day, datetime):
            day = day.date()
        elif not isinstance(day, date):
            try:
                day = date.fromisoformat(str(day))
            except (TypeError, ValueError) as error:
                raise ValueError(f"invalid delisting date: {symbol}") from error
        dates[symbol] = day
    return dates


@dataclass(frozen=True)
class WriteOff:
    """Terminal settlement of a position that can no longer trade."""

    day: date
    symbol: str
    units: Decimal
    mark: Decimal
    haircut: Decimal
    proceeds: Decimal
    basis: Decimal


class Settlement:
    """Stateful account settlement extracted from the historical runner."""

    DEFAULT_EXECUTION = MappingProxyType({
        "price": MappingProxyType({"model": "ratio", "params": MappingProxyType({"rate": "0.001", "tick": "0.01"})}),
        "quantity": MappingProxyType({"model": "capacity", "params": MappingProxyType({})}),
        "fees": MappingProxyType({"model": "dated", "params": MappingProxyType({"rounding": "none"})}),
        "tax": MappingProxyType({"model": "fifo", "params": MappingProxyType({})}),
        "check": MappingProxyType({"model": "cn_a_share", "params": MappingProxyType({"tick": "0.01", "min_qty": 100, "step": 100})}),
    })

    @classmethod
    def _copy(cls, value):
        return {key: cls._copy(item) if isinstance(item, Mapping) else item
                for key, item in value.items()} if isinstance(value, Mapping) else value

    @classmethod
    def resolve(cls, *, limits=None, execution=None, accounting='account'):
        from core.calculation import AllocationLimits
        from protocol import _limits, validate_execution

        if accounting not in {'account','research'}:
            raise ValueError('unsupported accounting model')
        if execution is None:
            execution = cls._copy(cls.DEFAULT_EXECUTION)
            if accounting == 'research':
                execution['tax']={'model':'none','params':{}}
        execution = validate_execution(execution)
        if accounting == 'research' and execution['tax']['model'] != 'none':
            raise ValueError('research accounting requires tax model none')
        step = execution["check"]["params"]["step"]
        if limits is None:
            limits = AllocationLimits(lot_size=step)
        elif isinstance(limits, dict):
            limits = _limits(limits, lot_size=step)
        elif isinstance(limits, AllocationLimits):
            limits = AllocationLimits(
                lot_size=step,
                stock_weight=limits.stock_weight,
                adv_fraction=limits.adv_fraction,
            )
        else:
            raise TypeError("limits must be AllocationLimits or a mapping")
        return limits, execution

    @classmethod
    def describe(cls, overrides):
        values = dict(overrides)
        haircut = _delisting_haircut(values.pop('delisting_haircut', None))
        values.pop('delistings', None)
        limits, execution = cls.resolve(**values)
        return {
            "module": f"{cls.__module__}:{cls.__name__}",
            "params": {
                "limits": {"lot_size": limits.lot_size,
                            "stock_weight": limits.stock_weight,
                            "adv_fraction": limits.adv_fraction},
                "execution": execution,
                "delisting_haircut": format(haircut, 'f'),
                **({'accounting':'research'} if overrides.get('accounting') == 'research' else {}),
            },
        }

    def __init__(self, initial_cash, fees, tax_policy, *, limits=None, execution=None,
                 accounting='account', delisting_haircut=None, delistings=None):
        from core.calculation import (AccountExecutionSession, AccountLedger,
                                      AccountDistributionLedger, AllocationLimits, TradeRules)

        limits, execution = self.resolve(limits=limits, execution=execution,accounting=accounting)

        self.limits = limits
        self.delisting_haircut = _delisting_haircut(delisting_haircut)
        self.delistings = _delisting_dates(delistings)
        self.trade_rules = TradeRules(execution, fees, tax_policy)
        self._research = ResearchBook(initial_cash,self.trade_rules,limits,
                                      delistings=self.delistings,
                                      haircut=self.delisting_haircut) if accounting == 'research' else None
        self.account = AccountLedger(initial_cash)
        self.execution = AccountExecutionSession(self.account, self.trade_rules)
        self.distributions = AccountDistributionLedger(self.account)
        self.taxes = self.trade_rules._tax_ledger
        self.tax_liabilities = []
        self.frames = []
        self.targets = []
        self.allocations = []
        self.points = []
        self.holdings = []
        self.postings = []
        self.registrations = []
        self._pending = None
        self._last_day = None
        self._following = None
        self._failed = False
        self._failure = None
        self._sealed = False

    @classmethod
    def dataset_parameters(cls, dataset):
        """Settlement inputs that come from data rather than configuration."""
        scope = getattr(dataset, "scope", None) or {}
        return {"delistings": scope.get("delistings") or {}}

    @staticmethod
    def validate_dataset(dataset, request, *, limits=None, execution=None, accounting='account',
                         delisting_haircut=None, delistings=None):
        from core.calculation import TradeRules

        _delisting_haircut(delisting_haircut)
        _delisting_dates(delistings)
        limits, execution = Settlement.resolve(limits=limits, execution=execution,accounting=accounting)
        if dataset.provenance.get('accounting','account') != accounting:
            raise ValueError('dataset accounting model does not match settlement')
        if dataset.provenance.get("tax", "fifo") != execution["tax"]["model"]:
            raise ValueError("dataset tax model does not match settlement")
        market = dataset.scope.get("market")
        if isinstance(market, Mapping) and market.get("execution") != execution["check"]["model"]:
            raise ValueError("market execution readiness does not match settlement")
        rules = TradeRules(execution, dataset.policies['fees'], dataset.policies['tax_policy'])
        return rules.check(phase='dataset', dataset=dataset, start=request.start.date())

    @property
    def cash(self):
        return self.account.cash if self._research is None else self._research.cash

    @property
    def lots(self):
        return self.account.lots

    def apply(self, record, following, trade_start=None):
        self._ensure_active()
        try:
            return self._apply(record, following, trade_start)
        except Exception as error:
            self.fail(error)
            raise

    def _ensure_active(self):
        if self._failed:
            raise ValueError("settlement has failed; partial result is evidence only")

    def fail(self, error=None):
        self.seal(error)

    def seal(self, error=None):
        self._failed = True
        self._failure = error
        self._sealed = True

    @staticmethod
    def _validate_day(record, day):
        import re
        if record.trade_date != day or record.frame.at.date() != day:
            raise ValueError('history day/frame do not match required calendar session')
        if record.liquidity_as_of >= day:
            raise ValueError('opening liquidity cannot use current/future session')
        for action in record.registrations:
            event = action.event
            if (not action.distribution_id or not event.executable
                    or event.registration_date != day
                    or not re.fullmatch('[0-9a-f]{64}', action.source_sha256)):
                raise ValueError('identified executable registration action required')
            if event.stock_dividend_per_share + event.reserve_to_stock_per_share > 0:
                if (not isinstance(action.share_credit_date, date)
                        or not event.operation_date <= action.share_credit_date <= event.stock_market_date):
                    raise ValueError('explicit share credit date required; listing date is not a substitute')

    def _register(self, action):
        from decimal import Decimal
        from core.calculation import calculate_entitlement, ShareDelivery

        lots = tuple(lot for lot in self.account.lots if lot.symbol == action.event.code)
        claim = calculate_entitlement(action.event, action.event.registration_date,
                                      sum(lot.shares for lot in lots))
        deliveries = []
        ratio = Decimal(str(action.event.stock_dividend_per_share)) + Decimal(str(action.event.reserve_to_stock_per_share))
        for lot in lots:
            shares = Decimal(lot.shares) * ratio
            if shares != shares.to_integral_value():
                raise ValueError('fractional lot allocation requires source evidence; no rounding')
            if shares:
                deliveries.append(ShareDelivery(lot.lot_id, lot.acquired, int(shares),
                                                action.share_credit_date, action.event.stock_market_date))
        self.distributions.register(action.distribution_id, claim, action.source_sha256, tuple(deliveries))
        return RegistrationRecord(action, claim, tuple(deliveries))

    def _apply(self, record, following, trade_start=None):
        if self._research is not None:
            return self._research.apply(record,following,trade_start)
        from dataclasses import replace
        from decimal import Decimal
        from protocol import AccountSnapshot
        from core.calculation import OpeningRiskSnapshot

        if self._pending is not None:
            raise ValueError("plan is required before the next apply")
        if self._following is not None and record.trade_date != self._following:
            raise ValueError("record trade_date must match previous following session")
        if self._last_day is not None and record.trade_date <= self._last_day:
            raise ValueError("history days must move forward")
        if following <= record.trade_date:
            raise ValueError("following session must be chronological")
        self._validate_day(record, record.trade_date)
        day = record.trade_date
        dead = [lot.symbol for lot in self.account.lots
                if self.delistings.get(lot.symbol) is not None
                and day > self.delistings[lot.symbol]]
        if dead:
            raise ValueError(
                "account accounting cannot settle a delisted holding "
                f"({dead[0]}): the position has no tradable observation and no write-off posting")
        due_dates = {p.due for p in self.taxes.pending.values() if p.due <= day}
        due_dates.update(self.distributions.due_dates(day))
        for when in sorted(due_dates | {day}):
            if self.account.as_of is not None and when < self.account.as_of:
                continue
            self.postings.extend(self.distributions.advance(when))
            self.taxes.advance(when)
            for payment in self.taxes.settle(when):
                self.account.record_cash(payment.event_id, payment.due, "dividend_tax", -payment.amount, payment.source_sha256)
        self.trade_rules.tax(day, phase='begin')
        claims = self.distributions.receivable_value(day, record.opening_marks)
        new_fills = self.execution.execute_open(
            day,
            record.bars,
            record.previous_closes,
            risk=OpeningRiskSnapshot(
                record.liquidity_as_of,
                record.opening_marks,
                record.opening_amount20,
                claims,
                self.trade_rules.tax(day, phase='liability'),
                self.limits,
            ),
            volume20=record.opening_volume20,
            cash_reserve=Decimal(0),
            eligible=record.opening_eligible,
        )
        self.trade_rules.tax(day, new_fills, phase='end')
        for payment in self.taxes.settle(day):
            self.account.record_cash(payment.event_id, day, "dividend_tax", -payment.amount, payment.source_sha256)
        claims = self.distributions.receivable_value(day, record.closing_marks)
        point = self.account.mark(day, record.closing_marks, claims, self.trade_rules.tax(day, phase='liability'))
        self.tax_liabilities.append((day, self.trade_rules.tax(day, phase='liability')))
        for action in record.registrations:
            self.registrations.append(self._register(action))
            self.taxes.register(
                action.distribution_id,
                action.event,
                action.stock_nominal,
                action.reserve_taxable,
                action.tax_source_sha256 if self.trade_rules.tax_config['model'] == 'fifo' else action.source_sha256,
                credit_date=action.share_credit_date,
            )
        actual = {}
        for lot in self.account.lots:
            actual[lot.symbol] = actual.get(lot.symbol, 0) + lot.shares
        tax_count = {}
        for lot in self.taxes.lots:
            tax_count[lot.symbol] = tax_count.get(lot.symbol, 0) + lot.shares
        if actual != tax_count:
            raise ValueError("account and tax share quantities differ")
        positions = {}
        sellable = {}
        for lot in self.account.lots:
            positions[lot.symbol] = positions.get(lot.symbol, Decimal(0)) + lot.shares
            if lot.tradable_from <= day:
                sellable[lot.symbol] = sellable.get(lot.symbol, Decimal(0)) + lot.shares
        active = trade_start is None or day >= trade_start
        frame = replace(record.frame, context={**record.frame.context, "next_session": following.isoformat(), "trading": active})
        snapshot = AccountSnapshot(frame.at, self.account.cash, point.equity, positions, sellable)
        self._pending = (record, following, frame, point, active)
        self._last_day = day
        self._following = following
        return frame, snapshot

    def plan(self, target, strategy_id):
        self._ensure_active()
        try:
            return self._plan(target, strategy_id)
        except Exception as error:
            self.fail(error)
            raise

    def _plan(self, target, strategy_id):
        if self._research is not None:
            return self._research.plan(target,strategy_id)
        from protocol import TargetSet
        from dataclasses import replace

        if self._pending is None:
            raise ValueError("apply is required before plan")
        record, following, frame, point, active = self._pending
        if not isinstance(strategy_id, str) or not strategy_id:
            raise ValueError("strategy_id is required")
        if target is not None:
            if not isinstance(target, TargetSet) or target.as_of != frame.at or target.source_id != strategy_id:
                raise ValueError("strategy target identity/time do not match decision")
        if target is None:
            portfolio = TargetSet(strategy_id, frame.at, {})
        else:
            portfolio = target
        plan = self.execution.apply_target(
            portfolio,
            next_session=following,
            equity=point.equity,
            raw_closes=record.closing_marks,
            amount20=record.closing_amount20,
            limits=self.limits,
            rebalance=active and target is not None,
        )
        self.frames.append(replace(frame, history={}))
        self.targets.append(target)
        self.allocations.append(plan)
        self.points.append(point)
        self.holdings.append((record.trade_date, self.account.lots))
        self._pending = None
        return plan

    def result(self):
        if self._research is not None:
            return self._research.result()
        return HistoryResult(
            tuple(self.frames),
            tuple(self.targets),
            tuple(self.allocations),
            self.execution.orders,
            self.execution.fills,
            self.execution.pending,
            self.account.order_cancellations,
            self.account.cash_events,
            tuple(self.points),
            tuple(self.holdings),
            tuple(self.postings),
            tuple(self.registrations),
            tuple(self.taxes.payments),
            tuple(self.tax_liabilities),
            tuple(self.taxes.pending.values()),
            self.taxes.lots,
        )


@dataclass(frozen=True)
class ResearchPosition:
    symbol: str
    shares: Decimal


class ResearchBook:
    """Adjusted investment units, next-open raw execution and costs; no dividend ledger."""

    def __init__(self,cash,rules,limits,*,delistings=None,haircut=DELISTING_HAIRCUT):
        self.cash=self.initial=cash
        self.rules,self.limits=rules,limits
        self.delistings=_delisting_dates(delistings)
        self.haircut=_delisting_haircut(haircut)
        self.writeoffs=[]
        self.units,self.basis,self.marks,self.raw,self.factors,self.liquidity={},{},{},{},{},{}
        self.target=self.current=None
        self.pending_symbols=set()
        self.following=None
        self.realized=Decimal(0)
        self.frames,self.targets,self.allocations,self.orders,self.fills,self.points,self.holdings=[],[],[],[],[],[],[]

    def apply(self,record,following,trade_start=None):
        from dataclasses import replace
        from core.calculation import AccountPoint,OpeningRiskSnapshot
        from protocol import AccountSnapshot,Fill,Side
        if self.current is not None or following<=record.trade_date or self.following is not None and record.trade_date!=self.following:
            raise ValueError('research sessions require one chronological apply/plan pair')
        if record.registrations:
            raise ValueError('research data must not include account distributions')
        factors={s:Decimal(v) for s,v in record.frame.context['back_factors'].items()}
        if any(not v.is_finite() or v<=0 for v in factors.values()):
            raise ValueError('research adjustment factors must be finite and positive')
        self.factors.update(factors)
        self.liquidity.update(record.opening_amount20)
        self.raw.update(record.opening_marks)
        self.marks.update({s:p*factors[s] for s,p in record.opening_marks.items()})
        self._write_off(record.trade_date)
        if self.target is not None:
            equity=self.cash+sum((u*self.marks[s] for s,u in self.units.items()),Decimal(0))
            shares={s:(u*self.factors[s]).quantize(Decimal('1e-12')) for s,u in self.units.items()}
            positions={s:int(q) for s,q in shares.items() if s in self.pending_symbols}
            risk_positions=dict(shares)
            target=replace(self.target,
                weights={s:w for s,w in self.target.weights.items() if s in self.pending_symbols},
                reasons={s:r for s,r in self.target.reasons.items() if s in self.pending_symbols})
            plan=self.rules.allocate(target,next_session=record.trade_date,equity=equity,
                holdings=positions,raw_closes=self.raw,amount20=self.liquidity,limits=self.limits)
            self.allocations.append(plan)
            unfinished=set()
            for order in plan.orders:
                self.orders.append(order)
                symbol=order.symbol;bar=record.bars.get(symbol)
                if bar is None or record.opening_eligible is not None and symbol not in record.opening_eligible:
                    unfinished.add(symbol)
                    self.fills.append(Fill(order.order_id,symbol,order.side,record.trade_date,0,0,0,0,0,'rejected','no_tradable_bar'))
                    continue
                reference=float(self.marks[symbol]/factors[symbol])
                price=self.rules.price(order,bar,order.requested_shares,reference,volume20=record.opening_volume20.get(symbol))
                quantity=self.rules.quantity(order,bar,price=price,cash=self.cash,positions=positions,
                    sellable=positions,reserve=Decimal(0),previous_close=reference,volume20=record.opening_volume20.get(symbol))
                quantity=min(quantity,int(bar.volume))
                price=self.rules.price(order,bar,quantity,reference,volume20=record.opening_volume20.get(symbol))
                reason=self.rules.check(order,bar,reference,price=price,quantity=quantity,positions=positions,sellable=positions)
                if reason is None and not Decimal(str(bar.low))<=price<=Decimal(str(bar.high)):
                    reason='outside_bar_range'
                if reason is None:
                    gross=price*quantity
                    fees=self.rules.fees(gross,order.side,record.trade_date,symbol=symbol,shares=quantity)
                    snapshot=OpeningRiskSnapshot(record.liquidity_as_of,
                        {s:self.marks[s]/self.factors[s] for s in set(risk_positions)|{symbol}},
                        self.liquidity,Decimal(0),Decimal(0),self.limits)
                    equity=self.rules.check(phase='opening_equity',cash=self.cash,
                        holdings=risk_positions,snapshot=snapshot)
                    preview=Fill(order.order_id,symbol,order.side,record.trade_date,quantity,float(price),
                        float(gross),float(fees.commission),float(fees.stamp_duty),'filled',
                        transfer_fee=float(fees.transfer_fee))
                    reason=self.rules.check(phase='opening_rejection',order=order,fill=preview,
                        equity=equity,holdings=risk_positions,snapshot=snapshot)
                if reason:
                    unfinished.add(symbol)
                    self.fills.append(Fill(order.order_id,symbol,order.side,record.trade_date,0,float(price),0,0,0,'rejected',reason))
                    continue
                if quantity < order.requested_shares:
                    unfinished.add(symbol)
                cost=fees.commission+fees.stamp_duty+fees.transfer_fee
                units=Decimal(quantity)/factors[symbol]
                old=self.units.get(symbol,Decimal(0))
                if order.side is Side.BUY:
                    self.cash-=gross+cost
                    self.units[symbol]=old+units
                    self.basis[symbol]=self.basis.get(symbol,Decimal(0))+gross+cost
                else:
                    units=old*(Decimal(quantity)/shares[symbol])
                    basis=self.basis[symbol]*(units/old)
                    self.realized+=gross-cost-basis
                    self.cash+=gross-cost
                    self.units[symbol]=old-units
                    self.basis[symbol]-=basis
                if self.cash<0 or self.units[symbol]<0:
                    raise ValueError('research execution exceeds cash or investment units')
                if self.units[symbol]==0:
                    del self.units[symbol];del self.basis[symbol]
                risk_positions[symbol]=risk_positions.get(symbol,0)+(quantity if order.side is Side.BUY else -quantity)
                if risk_positions[symbol]==0:
                    del risk_positions[symbol]
                self.fills.append(Fill(order.order_id,symbol,order.side,record.trade_date,quantity,float(price),float(gross),
                    float(fees.commission),float(fees.stamp_duty),'filled',transfer_fee=float(fees.transfer_fee)))
            self.pending_symbols=unfinished
            if not self.pending_symbols:
                self.target=None
        self.raw.update(record.closing_marks)
        self.marks.update({s:p*factors[s] for s,p in record.closing_marks.items()})
        value=sum((u*self.marks[s] for s,u in self.units.items()),Decimal(0))
        point=AccountPoint(record.trade_date,self.cash,value,Decimal(0),Decimal(0),self.cash+value,
            self.realized,value-sum(self.basis.values(),Decimal(0)),Decimal(0))
        active=trade_start is None or record.trade_date>=trade_start
        frame=replace(record.frame,context={**record.frame.context,'trading':active,'next_session':following.isoformat()})
        self.current=(frame,active);self.following=following
        self.frames.append(replace(frame,fields={},history={},context={k:v for k,v in frame.context.items() if k!='back_factors'}))
        self.points.append(point)
        self.holdings.append((record.trade_date,tuple(ResearchPosition(s,u)
            for s,u in self.units.items() if u>0)))
        return frame,AccountSnapshot(frame.at,self.cash,point.equity,self.units,self.units)

    def _delisted_on(self,symbol):
        day=self.delistings.get(symbol)
        if day is None:
            from protocol import normalize_security_id
            try: day=self.delistings.get(normalize_security_id(symbol))
            except ValueError: day=None
        return day

    def _write_off(self,day):
        """Terminal state for holdings whose exchange listing has ended.

        A delisted identity never produces another bar, so a sell order can never
        fill.  Without this step the position would be marked at its last observed
        close forever, keeping cash out of the book while inflating equity.
        """
        for symbol in sorted(self.units):
            delisted=self._delisted_on(symbol)
            if delisted is None or day<=delisted: continue
            units=self.units.pop(symbol)
            basis=self.basis.pop(symbol,Decimal(0))
            mark=self.marks.pop(symbol,Decimal(0))
            self.raw.pop(symbol,None)
            self.pending_symbols.discard(symbol)
            proceeds=units*mark*self.haircut
            self.cash+=proceeds
            self.realized+=proceeds-basis
            self.writeoffs.append(WriteOff(day,symbol,units,mark,self.haircut,proceeds,basis))
        if self.target is not None and not self.pending_symbols:
            self.target=None

    def plan(self,target,strategy_id):
        from protocol import TargetSet
        if self.current is None:
            raise ValueError('research apply is required before plan')
        frame,active=self.current
        if target is not None and (not isinstance(target,TargetSet) or target.source_id!=strategy_id or target.as_of!=frame.at):
            raise ValueError('strategy target identity/time do not match decision')
        if not active:
            self.target=None
            self.pending_symbols=set()
        elif target is not None:
            self.target=target
            self.pending_symbols=set(target.weights) | set(self.units)
        self.targets.append(target);self.current=None

    def result(self):
        return HistoryResult(tuple(self.frames),tuple(self.targets),tuple(self.allocations),tuple(self.orders),tuple(self.fills),(),(),(),
            tuple(self.points),tuple(self.holdings),(),(),(),(),(),())
