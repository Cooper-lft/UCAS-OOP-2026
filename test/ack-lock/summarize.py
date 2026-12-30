"""整理 ACK 锁机制对照与集群运行结果，生成便于比较的 CSV。"""

import argparse
import csv
import json
from pathlib import Path
from statistics import median


def save(path, rows):
    """将字典列表 rows 写入 path 指向的 CSV 文件。"""
    with path.open('w', newline='', encoding='utf-8-sig') as stream:
        writer = csv.DictWriter(stream, list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def mechanisms(path, out):
    """读取 path 下逐轮锁实验数据，计算中位数并写入 out。"""
    with (path / 'measurements.csv').open(newline='', encoding='utf-8') as stream:
        rows = list(csv.DictReader(stream))
    runs = {}
    for row in rows:
        key = row['workload'], row['group'], int(row['repeat'])
        runs.setdefault(key, []).append(row)
    results = []
    for (workload, group), values in sorted({pair[:2]: [r for k, r in runs.items() if k[:2] == pair[:2]]
                                            for pair in runs}.items()):
        last = [r[-1] for r in values]
        changes = [(int(r[-1]['heap_bytes']) - int(r[0]['heap_bytes'])) / 1024 ** 2 for r in values]
        results.append(dict(workload=workload, group=group, repeats=len(values), operations=int(last[0]['operations']),
                            drained_entries=int(last[0]['lock_count']),
                            final_heap_mib_median=round(median(int(x['heap_bytes']) for x in last) / 1024 ** 2, 3),
                            heap_growth_mib_median=round(median(changes), 3),
                            final_private_mib_median=round(median(int(x['private_bytes']) for x in last) / 1024 ** 2, 3),
                            private_growth_mib_median=round(median((int(r[-1]['private_bytes']) - int(r[0]['private_bytes'])) / 1024 ** 2 for r in values), 3),
                            operations_per_second_median=round(median(int(r[-1]['operations']) * 1e9 / sum(int(x['batch_ns']) for x in r) for r in values)),
                            allocated_bytes_per_operation_median=round(median(sum(int(x['allocated_bytes']) for x in r) / int(r[-1]['operations']) for r in values), 2) if workload != 'sqlite' else '',
                            batch_sample_p99_us_median=round(median(int(x['latency_p99_ns']) for r in values for x in r[1:]) / 1000, 2) if workload != 'sqlite' else ''))
    save(out / 'mechanism-summary.csv', results)


def cluster(paths, out):
    """读取 paths 中各次集群实验，整理投递、资源消耗和清理结果并写入 out。"""
    rows = []
    for path in paths:
        for case in json.loads((path / 'comparison.json').read_text(encoding='utf-8')):
            raw = path / case['group'] / 'runs' / case['directory']
            with (raw / 'totals.csv').open(newline='', encoding='utf-8') as stream:
                samples = list(csv.DictReader(stream))
            steady = [int(row['private_bytes']) for row in samples if row['phase'] == 'steady']
            peak = case.get('job_peak_commit_bytes')
            rows.append(dict(experiment=path.name, group=case['group'], servers=case['servers'], clients=case['clients'],
                repeat=case['repeat'], result=case['result'], reason=case['reason'], published=case.get('submitted'),
                expected=case.get('expected_deliveries'), unique_receipts=case.get('handler_unique_receipts'),
                duplicates=case.get('duplicate_handler_receipts'), within_1s_ratio=case.get('within_1s_ratio'),
                reported_handler_p99_ms=case.get('handler_latency_p99_ms'), final_values=case.get('final_values_correct'),
                steady_peak_private_mib=round(max(steady) / 1024 ** 2, 1) if steady else '',
                job_peak_gib=round(peak / 1024 ** 3, 3) if peak else '',
                cleanup_ok=case.get('cleanup_owned_jvms_exited'), directory=case['directory']))
    if rows:
        save(out / 'cluster-summary.csv', rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--mechanisms', type=Path, required=True)
    parser.add_argument('--cluster', type=Path, nargs='+', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    mechanisms(args.mechanisms, args.output)
    cluster(args.cluster, args.output)
