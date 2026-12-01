"""Detect a concentrated intraday buying burst, net of U-shaped seasonality.

A daily turnover surge cannot tell a state-team basket from a retail stampede:
both lift the daily amount. The distinguishing signal is *when* the volume
arrived. A state team crosses a short window in one directed push; organic flow
follows the market's normal U-shaped intraday profile.

Absolute concentration alone is a trap. On 2026-12-01 sh.510300 the largest
15-minute window held 48.7% of the day's amount (14:50-15:00) — yet that is the
ordinary closing call auction, not a burst. The measurement therefore uses a
*residual* against a same-bucket baseline: the classic intraday-volume anomaly
formulation, matching the exchange's own "short-window large trade" test.

Pure calculation, no I/O: safe to import from both the runtime radar and local
strategy probes.
"""
from __future__ import annotations

# 8 half-hour buckets of the A-share session, research-calibrated U shape.
U_SHAPE_8 = [.215, .140, .115, .090, .095, .100, .105, .155]

# Broad-based basket the radar watches (registry national_team rule).
WATCHLIST = (
    "sh.510300", "sh.510310", "sz.159919", "sh.510330", "sh.510050",
    "sh.510500", "sh.512500", "sh.512100", "sz.159845", "sh.588000",
    "sh.588080", "sz.159915",
)


def u_shape_buckets(count: int) -> list[float]:
    """Expand the 8-bucket U shape to `count` equal buckets, normalised to 1."""
    per_bucket = count // len(U_SHAPE_8)
    if per_bucket < 1:
        raise ValueError('bucket count must be a multiple of 8')
    per = [v / per_bucket for v in U_SHAPE_8 for _ in range(per_bucket)]
    total = sum(per)
    return [v / total for v in per]


def bucket_shares(amounts: list[float]) -> list[float]:
    total = sum(amounts)
    if total <= 0:
        return [0.0] * len(amounts)
    return [a / total for a in amounts]


def analyse(amounts: list[float], *, baseline: list[float] | None = None,
            window: int = 3, exempt_edges: int = 2,
            threshold: float = 0.10) -> dict:
    """Return burst measurements for one session's per-bucket amounts.

    `baseline` is the expected share per bucket (default: U shape). The first
    and last `exempt_edges` buckets are opening/closing auctions — structurally
    heavy, so a burst there is excluded rather than reported.
    """
    if not amounts or window < 1 or window > len(amounts):
        raise ValueError('invalid amounts or window')
    base = baseline or u_shape_buckets(len(amounts))
    if len(base) != len(amounts):
        raise ValueError('baseline length must match amounts')
    shares = bucket_shares(amounts)
    residual = [observed - expected for observed, expected in zip(shares, base)]
    inner = range(exempt_edges, len(shares) - exempt_edges - window + 1)
    best_start = max(inner, key=lambda i: sum(residual[i:i + window]), default=None)
    best = sum(residual[best_start:best_start + window]) if best_start is not None else 0.0
    raw_starts = range(len(shares) - window + 1)
    raw_start = max(raw_starts, key=lambda i: sum(shares[i:i + window]))
    return {
        'total_amount': sum(amounts),
        'raw_window_share': sum(shares[raw_start:raw_start + window]),
        'raw_window_start': raw_start,
        'residual_window_share': round(best, 4),
        'residual_window_start': best_start,
        'burst': best >= threshold,
        'threshold': threshold,
        'window_buckets': window,
    }
