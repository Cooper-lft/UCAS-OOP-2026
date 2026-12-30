"""在真实 SQLite 驱动上比较指定次数的 ACK 查询是否留下语句。"""

import argparse
import csv
import json
from pathlib import Path
import re
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
# JDBC 对照复用历史源码和 Windows 内存采样工具。
sys.path.insert(0, str(HERE.parent / 'ack-lock'))
from prepare import JAVA, prepare
from windows_metrics import Job, process_memory, system_memory


def run(root, group, variant, operations):
    """执行一组 JDBC 查询。root 是输出目录，group 是实验编号，variant 是编译版本，operations 是查询次数。返回语句数及内存统计。"""
    out = root / group
    out.mkdir()
    cp, manifest = prepare(variant, [HERE / 'SqliteStatementProbe.java'])
    (out / 'compiled.json').write_bytes(manifest.read_bytes())
    command = [str(JAVA / 'java.exe'), '-Xms32m', '-Xmx128m', '-XX:NativeMemoryTracking=summary',
               '-Djava.io.tmpdir=' + str(out), '-Dorg.slf4j.simpleLogger.defaultLogLevel=error',
               '-cp', cp, 'SqliteStatementProbe', 'baseline', str(operations), '2500']
    (out / 'command.json').write_text(json.dumps(command, indent=2))
    samples = []
    job = Job(1024 ** 3)
    try:
        with (out / 'stdout.csv').open('wb') as stdout, (out / 'stderr.txt').open('wb') as stderr:
            process = subprocess.Popen(command, stdout=stdout, stderr=stderr, cwd=out)
            job.assign(process)
            deadline = time.monotonic() + 90
            while process.poll() is None:
                if time.monotonic() >= deadline or system_memory()['avail_page'] < 512 * 1024 ** 2:
                    raise RuntimeError('JDBC probe duration or host memory limit reached')
                try:
                    samples.append((int(time.time() * 1000), process_memory(process._handle)['private_bytes']))
                except OSError:
                    if process.poll() is None:
                        raise
                time.sleep(.2)
            if process.returncode:
                raise RuntimeError(f'{out} exited {process.returncode}')
    finally:
        job.close()
        with (out / 'memory.csv').open('w', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(['epoch_ms', 'private_bytes'])
            writer.writerows(samples)
    with (out / 'stdout.csv').open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    stderr = (out / 'stderr.txt').read_text()
    times = re.findall(r'epoch_ms=(\d+)', stderr)
    start, end = map(int, [times[0], times[-1]])
    def average_at(stamp):
        """计算 stamp 所指检查点后的私有提交内存均值，返回 MiB。"""
        values = [memory for epoch, memory in samples if stamp + 300 <= epoch <= stamp + 2200]
        return sum(values) / len(values) / 1024 ** 2
    first, last = rows[0], rows[-1]
    resources = int(last['driver_live_statements'])
    assert int(last['operations']) == operations and last['status'] == 'OK'
    assert resources == (operations + 1 if group == 'A' else 0)
    return dict(group=group, operations=operations, live_start=int(first['driver_live_statements']),
                live_end=resources, private_start_mib=average_at(start), private_end_mib=average_at(end),
                used_java_heap_end_mib=int(last['after_gc_heap_bytes']) / 1024 ** 2)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--operations', type=int, default=100000)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    results = []
    for group, variant in [('A', 'original'), ('B', 'fixed'), ('D', 'extension')]:
        results.append(run(output, group, variant, args.operations))
        print(results[-1], flush=True)
        (output / 'comparison.json').write_text(json.dumps(results, indent=2))
