"""Provider calls for one-off ETF seeding, kept inside the collect boundary.

The seeding CLI in ``tools/`` is only a writer of local standard tables; every
network call belongs here so provider libraries stay out of persistence code.
"""
from __future__ import annotations


def etf_directory():
    """Return the Sina ETF directory as plain rows."""
    import akshare as ak
    return ak.fund_etf_category_sina(symbol='ETF基金').to_dict('records')


def etf_history(symbol):
    """Return raw daily bars for one Sina ETF symbol."""
    import akshare as ak
    return ak.fund_etf_hist_sina(symbol=symbol).to_dict('records')
