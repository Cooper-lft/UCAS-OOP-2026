"""在同样的资源预算和发布负载下，对比原线程池与共享线程池的实际 Ripple 集群。"""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'ack-lock'))
from prepare import prepare, JAVA
import run_scale


class ForwardingCase(run_scale.Case):
    """以相同的集群脚本运行两种客户端线程池策略。"""

    def start(self, label, main, props):
        """按 label 和 main 启动 JVM，props 含端口等配置，客户端额外传入转发策略。"""
        if label.startswith('c'):
            props = dict(props)
            props['ripple.forwarding.legacy'] = str(self.args.variant == 'legacy').lower()
            # 固定同一配置的订阅节点，两种方案的客户端分组和转发目标一致。
            props['candidateCount'] = 1
            props['ripple.forwarding.workers'] = 8
            props['ripple.forwarding.capacity'] = 256
        super().start(label, main, props)


def main():
    """解析档位与内存预算，轮换执行两种方案并保存逐轮投递和内存结果。"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--clients', nargs='+', type=int, default=[8, 24, 25])
    parser.add_argument('--repeat', type=int, default=1)
    parser.add_argument('--duration', type=float, default=20.0)
    parser.add_argument('--rate', type=float, default=1.0)
    parser.add_argument('--budget-gib', type=float, default=4.0)
    parser.add_argument('--output', type=Path, required=True)
    options = parser.parse_args()
    root = options.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    cp, manifest = prepare('extension')
    run_scale.JAVA = JAVA
    results = []
    for repeat in range(1, options.repeat + 1):
        for index, count in enumerate(options.clients):
            variants = ('legacy', 'shared') if (index + repeat) % 2 else ('shared', 'legacy')
            for variant in variants:
                run_scale.ROOT = root / variant
                runtime = run_scale.ROOT / 'runtime'
                runtime.mkdir(parents=True, exist_ok=True)
                (runtime / 'compiled.json').write_bytes(manifest.read_bytes())
                config = argparse.Namespace(
                    axis='client', variant=variant, profile='cpu2', rate=options.rate, duration=options.duration,
                    settle=2, idle_seconds=3, drain_seconds=8, diagnose=False, payload_bytes=1024,
                    delivery_target=.999, budget_gib=options.budget_gib, key_count=1)
                result = ForwardingCase(config, 3, count, repeat, cp).run()
                row = dict(variant=variant, **result)
                if row['result'] == 'PASS' and (
                        not row.get('dispatch_receipts')
                        or row.get('handler_unique_receipts') != row.get('expected_deliveries')):
                    row['result'] = 'FAIL'
                    row['reason'] = 'no forwarding path or missing deliveries'
                results.append(row)
                (root / 'comparison.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
                print({key: row.get(key) for key in ('variant', 'clients', 'result', 'reason', 'dispatch_receipts',
                      'job_peak_commit_bytes', 'handler_unique_receipts', 'within_1s_ratio')}, flush=True)


if __name__ == '__main__':
    main()
