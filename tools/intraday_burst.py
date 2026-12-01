"""CLI entry point for the intraday burst detector.

The calculation itself lives in ``collect.intraday`` so the runtime radar and
this strategy probe share one implementation. This wrapper keeps the original
``python tools/intraday_burst.py <file>`` interface working.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from collect.intraday import (  # noqa: E402,F401
    U_SHAPE_8, WATCHLIST, analyse, bucket_shares, u_shape_buckets,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input', help='JSON file: list of per-bucket amounts')
    parser.add_argument('--window', type=int, default=3, help='window in buckets')
    parser.add_argument('--threshold', type=float, default=0.10,
                        help='residual share that marks a burst')
    args = parser.parse_args()
    with open(args.input, encoding='utf-8') as handle:
        amounts = json.load(handle)
    print(json.dumps(analyse(amounts, window=args.window,
                             threshold=args.threshold), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
