"""逐个源探活：按注册表里的 defaults 构造最小请求，只跑网络，不碰数据库。

用法：python tools/probe_sources.py [源id ...]
"""
import json
import pathlib
import signal
import sys
import time
import traceback

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from collect import methods as M  # noqa: E402

REGISTRY = json.loads((ROOT / 'data/source/registry/sources.json').read_text())
TODAY = '2026-12-01'


class Alarm(Exception):
    pass


def _alarm(signum, frame):
    raise Alarm('超时')


def request_for(source):
    defaults = dict(source.get('defaults') or {})
    request = {**defaults}
    request.setdefault('start', '2026-11-01')
    request.setdefault('end', TODAY)
    if source.get('fields'):
        request.setdefault('fields', source['fields'])
    if source.get('frequency'):
        request.setdefault('frequency', 'd')
    if 'adjustment' in (source.get('modes') or []) or source.get('data_type') in ('daily', 'quotes'):
        request.setdefault('adjustment', '3')
    return request


def probe(source, timeout=45):
    name = source.get('method')
    factory = M.DEFAULT_METHODS.get(name)
    if factory is None:
        return {'id': source['id'], 'method': name, 'state': '未实现', 'detail': '分发表里没有'}
    signal.signal(signal.SIGALRM, _alarm)
    signal.alarm(timeout)
    started = time.perf_counter()
    try:
        packet = factory({}).collect(request_for(source))
        rows = len(packet.get('records') or [])
        return {'id': source['id'], 'method': name, 'state': '成功',
                'detail': f'{rows} 行', 'seconds': time.perf_counter() - started}
    except Alarm:
        return {'id': source['id'], 'method': name, 'state': '超时', 'detail': f'>{timeout}s'}
    except Exception as error:
        return {'id': source['id'], 'method': name, 'state': '失败',
                'detail': f'{type(error).__name__}: {str(error)[:110]}',
                'seconds': time.perf_counter() - started}
    finally:
        signal.alarm(0)


def main():
    wanted = set(sys.argv[1:])
    rows = []
    for source in REGISTRY['sources']:
        if source.get('method') is None:
            continue
        if wanted and source['id'] not in wanted:
            continue
        result = probe(source)
        rows.append(result)
        seconds = f"{result.get('seconds', 0):6.2f}s" if 'seconds' in result else '     -'
        print(f"{result['id']:<22} {result['method']:<22} {result['state']:<4} {seconds}  {result['detail']}",
              flush=True)
    failed = [row for row in rows if row['state'] not in ('成功',)]
    print(f"\n成功 {len(rows) - len(failed)} / {len(rows)}；异常 {len(failed)}")
    for row in failed:
        print('  -', row['id'], row['state'], row['detail'])


if __name__ == '__main__':
    main()
