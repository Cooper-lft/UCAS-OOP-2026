"""对比原锁、固定分段锁和引用计数动态锁的内存与耗时。"""

import argparse
import csv
import json
from pathlib import Path
import subprocess
import time

from prepare import HERE, JAVA, prepare
from windows_metrics import Job, process_memory, system_memory


def run(root, mode, workload, repeat, count, cp):
    """运行一轮锁实验。root 是结果目录，mode 是锁策略，workload 是负载，repeat 是轮次，count 是操作数，cp 是类路径。返回各测量点。"""
    out = root / f'{workload}-{mode}-r{repeat}'
    out.mkdir()
    command = [str(JAVA / 'java.exe'), '-Xms32m', '-Xmx192m', '-XX:ActiveProcessorCount=2',
               '-Djava.io.tmpdir=' + str(out), '-Dorg.slf4j.simpleLogger.defaultLogLevel=error']
    if mode.startswith('C'):
        command += ['-Dripple.sqlite.ackLockStripes=' + mode[1:]]
    main = 'ripple.common.storage.sqlite.AckBenchmark'
    command += ['-cp', cp, main, mode, workload, str(count)]
    (out / 'command.json').write_text(json.dumps(command, indent=2), encoding='utf-8')
    samples = []
    job = Job(1024 ** 3)
    try:
        with (out / 'stdout.csv').open('wb') as stdout, (out / 'stderr.txt').open('wb') as stderr:
            proc = subprocess.Popen(command, stdout=stdout, stderr=stderr, cwd=out)
            job.assign(proc)
            deadline = time.monotonic() + 120
            while proc.poll() is None:
                if time.monotonic() >= deadline or system_memory()['avail_page'] < 512 * 1024 ** 2:
                    proc.kill()
                    proc.wait(timeout=5)
                    raise RuntimeError('probe timeout or low host commit space')
                try:
                    samples.append({'epoch_ms': int(time.time() * 1000), **process_memory(proc._handle)})
                except OSError:
                    if proc.poll() is None:
                        raise
                time.sleep(.10)
            if proc.returncode:
                raise RuntimeError(f'{out} exited {proc.returncode}')
    finally:
        job.close()
        with (out / 'memory.csv').open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, ['epoch_ms', 'private_bytes', 'working_set', 'peak_working_set'])
            writer.writeheader()
            writer.writerows(samples)
    with (out / 'stdout.csv').open(newline='', encoding='utf-8') as stream:
        rows = [{k: int(v) for k, v in row.items()} for row in csv.DictReader(stream)]
    for row in rows:
        window = [x['private_bytes'] for x in samples if row['epoch_ms'] + 80 <= x['epoch_ms'] <= row['epoch_ms'] + 565]
        if not window:
            raise RuntimeError(f'missing memory checkpoint {row} in {out}')
        row.update(workload=workload, group=mode, repeat=repeat, private_bytes=round(sum(window) / len(window)))
    last = rows[-1]
    expected = (16 if workload == 'hot' else count) if mode == 'B' else (0 if mode == 'D' else int(mode[1:]))
    if last['operations'] != count or last['lock_count'] != expected:
        raise AssertionError(last)
    print(workload, mode, repeat, 'drained locks:', last['lock_count'], flush=True)
    return rows


def main():
    """读取轮次和操作数，编译对照版本，依次运行唯一 UUID、热点 UUID 和 SQLite 更新负载。"""
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--repeat', type=int, default=3)
    parser.add_argument('--operations', type=int, default=500000)
    parser.add_argument('--sqlite-operations', type=int, default=10000)
    args = parser.parse_args()
    root = args.output.resolve()
    root.mkdir(parents=True)
    (root / 'environment.json').write_text(json.dumps({'arguments': vars(args) | {'output': str(root)},
        'java': subprocess.run([str(JAVA / 'java.exe'), '-version'], capture_output=True, text=True).stderr,
        'host_memory': system_memory()}, indent=2), encoding='utf-8')
    extension, manifest = prepare('extension', [HERE / 'AckBenchmark.java'])
    fixed, fixed_manifest = prepare('fixed', [HERE / 'AckBenchmark.java'])
    (root / 'extension-compiled.json').write_bytes(manifest.read_bytes())
    (root / 'fixed-compiled.json').write_bytes(fixed_manifest.read_bytes())
    groups = ['B', 'C64', 'C256', 'C1024', 'D']
    all_rows = []
    for repeat in range(1, args.repeat + 1):
        order = groups[(repeat-1) % len(groups):] + groups[:(repeat-1) % len(groups)]
        for workload in ['unique', 'hot', 'sqlite']:
            for mode in order:
                if workload == 'sqlite' and mode not in ('B', 'C256', 'D'):
                    continue
                classpath = fixed if mode == 'B' and workload == 'sqlite' else extension
                all_rows.extend(run(root, mode, workload, repeat,
                                    args.sqlite_operations if workload == 'sqlite' else args.operations, classpath))
                with (root / 'measurements.csv').open('w', newline='', encoding='utf-8') as stream:
                    writer = csv.DictWriter(stream, list(all_rows[0]))
                    writer.writeheader()
                    writer.writerows(all_rows)


if __name__ == '__main__':
    main()
