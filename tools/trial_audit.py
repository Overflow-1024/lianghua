"""Audit every saved backtest as a trial, and deflate the winner for selection.

The search record already exists: each experiment owns a summary with its
Sharpe, its observation count and the interval it covered. What was missing is
the denominator. A Sharpe of 0.89 picked out of eighteen attempts is not the
same claim as a Sharpe of 0.89 from a single pre-registered test, and reading
only the numerator is how a search convinces itself it found alpha that is
actually the maximum of noise.

This tool reconstructs the trials already spent, computes the Sharpe expected
from the best of N skill-less trials (False Strategy Theorem), and reports the
Deflated Sharpe Ratio: the probability the winner still clears zero once that
selection effect is removed.

    python tools/trial_audit.py
    python tools/trial_audit.py --threshold 0.95 --json out.json

Reads only saved summaries. Never opens the catalog, so it is safe to run while
the service is up.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from pathlib import Path

EULER = 0.5772156649015329
DEFAULT_ROOT = Path('data/research/experiments')


def _phi_inverse(p: float) -> float:
    return statistics.NormalDist().inv_cdf(p)


def _phi(p: float) -> float:
    return statistics.NormalDist().cdf(p)


def expected_max_sharpe(mean: float, sigma: float, trials: int) -> float:
    """Sharpe the best of `trials` skill-less attempts is expected to show."""
    if trials < 2 or sigma <= 0:
        return mean
    z = ((1 - EULER) * _phi_inverse(1 - 1 / trials)
         + EULER * _phi_inverse(1 - 1 / (trials * math.e)))
    return mean + sigma * z


def probabilistic_sharpe(sharpe: float, benchmark: float, observations: int) -> float:
    """P(true Sharpe > benchmark), normal-returns form, no skew/kurtosis data."""
    if observations < 3:
        return 0.0
    return _phi((sharpe - benchmark) * math.sqrt(observations - 1))


def collect(root: Path) -> list[dict]:
    trials = []
    for path in sorted(root.glob('*/summary.json')):
        try:
            summary = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        name = summary.get('name') or path.parent.name
        for run in (summary.get('runs') or {}).values():
            metrics = run.get('metrics') or {}
            sharpe = metrics.get('sharpe')
            if not isinstance(sharpe, (int, float)):
                continue
            trials.append({
                'name': name,
                'start': str(run.get('start'))[:10],
                'end': str(run.get('end'))[:10],
                'sharpe': float(sharpe),
                'observations': int(metrics.get('observations') or 0),
                'cagr': metrics.get('cagr'),
                'max_drawdown': metrics.get('max_drawdown'),
            })
    return trials


def audit(trials: list[dict]) -> list[dict]:
    groups: dict[tuple[str, str], list[dict]] = {}
    for row in trials:
        groups.setdefault((row['start'], row['end']), []).append(row)
    report = []
    for (start, end), rows in sorted(groups.items()):
        sharpes = [row['sharpe'] for row in rows]
        count = len(sharpes)
        mean = statistics.fmean(sharpes)
        sigma = statistics.stdev(sharpes) if count > 1 else 0.0
        benchmark = expected_max_sharpe(mean, sigma, count)
        best = max(rows, key=lambda row: row['sharpe'])
        report.append({
            'start': start,
            'end': end,
            'trials': count,
            'mean_sharpe': mean,
            'sigma_sharpe': sigma,
            'luck_sharpe': benchmark,
            'best_name': best['name'],
            'best_sharpe': best['sharpe'],
            'best_cagr': best['cagr'],
            'best_drawdown': best['max_drawdown'],
            'observations': best['observations'],
            'probability': probabilistic_sharpe(best['sharpe'], benchmark,
                                                best['observations']),
        })
    return report


def render(report: list[dict], threshold: float) -> str:
    lines = ['| 区间 | 试验数 | Sharpe 均值 | 运气线 | 最佳 | 最佳 Sharpe | DSR | 结论 |',
             '|---|---:|---:|---:|---|---:|---:|---|']
    for item in report:
        verdict = '撑得住' if item['probability'] >= threshold else '不超出运气'
        lines.append(
            f"| {item['start']}~{item['end']} | {item['trials']} "
            f"| {item['mean_sharpe']:.2f} | {item['luck_sharpe']:.2f} "
            f"| {item['best_name']} | {item['best_sharpe']:.2f} "
            f"| {item['probability']:.3f} | {verdict} |")
    survived = [item for item in report if item['probability'] >= threshold]
    lines.append('')
    lines.append(f'门槛 DSR ≥ {threshold:.2f}：{len(survived)}/{len(report)} 个区间有策略通过。')
    return '\n'.join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=DEFAULT_ROOT)
    parser.add_argument('--threshold', type=float, default=0.95)
    parser.add_argument('--json', type=Path, default=None)
    args = parser.parse_args()

    trials = collect(args.root)
    if not trials:
        print('没有找到已保存的回测结果。')
        return 1
    report = audit(trials)
    print(render(report, args.threshold))
    if args.json:
        args.json.write_text(json.dumps({'trials': trials, 'report': report},
                                        ensure_ascii=False, indent=2))
        print(f'\n明细已写入 {args.json}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
