"""用相同的集群负载比较不同 ACK 锁和 JDBC 方案。"""

import argparse
import json
from pathlib import Path
import shutil

from prepare import HERE, JAVA, prepare
import run_scale


def main():
    """读取服务器和客户端组合与内存预算，运行所有选定对照组并保存结果。"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--cases', required=True, help='comma-separated server:client pairs')
    parser.add_argument('--groups', default='B,C,D', help='A, B, C, D; comma separated')
    parser.add_argument('--duration', type=float, default=30)
    parser.add_argument('--rate', type=float, default=1)
    parser.add_argument('--budget-gib', type=float, default=4)
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--key-count', type=int, default=8)
    parser.add_argument('--stripes', type=int, default=256)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    run_scale.JAVA = JAVA
    groups = args.groups.split(',')
    cases = [tuple(map(int, case.split(':'))) for case in args.cases.split(',')]
    variants = {'A': 'original', 'B': 'fixed', 'C': 'extension', 'D': 'extension'}
    paths = {group: prepare(variants[group]) for group in groups}
    results = []
    for repeat in range(1, args.repeat + 1):
        for servers, clients in cases:
            for group in groups[(repeat-1) % len(groups):] + groups[:(repeat-1) % len(groups)]:
                cp, manifest = paths[group]
                run_scale.ROOT = root / group
                runtime = run_scale.ROOT / 'runtime'
                runtime.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(manifest, runtime / 'compiled.json')
                config = argparse.Namespace(group=group, axis='server', profile='cpu2', rate=args.rate,
                    duration=args.duration, settle=2, idle_seconds=3, drain_seconds=5, diagnose=False,
                    payload_bytes=1024, delivery_target=.999, budget_gib=args.budget_gib,
                    stripes=args.stripes if group == 'C' else None, key_count=args.key_count)
                result = run_scale.Case(config, servers, clients, repeat, cp).run()
                results.append(dict(group=group, **result))
                (root / 'comparison.json').write_text(json.dumps(results, indent=2), encoding='utf-8')


if __name__ == '__main__':
    main()
