"""Summarize a completed verify.ps1 -PoolBenchmark run while Prometheus retains the samples."""
import csv
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen


def peak(metric, start, end):
    query = 'hikaricp_connections_' + metric + '{job="notify-api"}'
    args = urlencode(dict(query=query, start=start, end=end, step=2))
    with urlopen('http://127.0.0.1:19090/api/v1/query_range?' + args, timeout=10) as response:
        rows = json.load(response)['data']['result']
    values = [float(value) for row in rows for _, value in row['values']]
    if not values:
        raise ValueError(f'Missing {metric} samples for {start}..{end}')
    return int(max(values))


def summarize(path):
    samples = {}
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        case, phase, *values = line.split()
        samples[case, phase] = list(map(int, values))
    for case in ('500-30', '100-30', '50-30', '100-20', '100-50'):
        before, after = samples[case, 'before'], samples[case, 'after']
        start, end = before[0], after[0]
        _, transactions, ps, locks, wait = [a - b for a, b in zip(after, before)]
        batch, pool = case.split('-')
        if peak('max', start, end) != int(pool):
            raise ValueError(f'Unexpected pool size for {case}')
        active, pending = (peak(key, start, end) for key in ('active', 'pending'))
        log = path.with_name(path.name.removesuffix('-db.tsv') + '-' + case + '.log')
        content = log.read_text(encoding='utf8', errors='replace')
        rounds = re.findall(r'\[burst\] limited=false clients=64 n=1400 qps=([\d.]+) p50Ms=([\d.]+) p95Ms=([\d.]+) p99Ms=([\d.]+) deliverySeconds=([\d.]+)', content)
        if len(rounds) != 3 or 'BUILD SUCCESS' not in content:
            raise ValueError(f'Incomplete benchmark for {case}')
        for i, values in enumerate(rounds, 1):
            yield [batch, pool, i, *values, start, end, active, pending, transactions,
                   round(ps / transactions / 1e9, 3), locks, wait]


if __name__ == '__main__':
    rows = list(summarize(Path(sys.argv[1])))
    with open(sys.argv[2], 'w', newline='', encoding='utf8') as out:
        writer = csv.writer(out)
        writer.writerow('batch pool round qps p50_ms p95_ms p99_ms delivery_s group_start group_end group_active_peak group_pending_peak group_transactions group_tx_mean_ms group_row_lock_waits group_row_lock_ms'.split())
        writer.writerows(rows)
