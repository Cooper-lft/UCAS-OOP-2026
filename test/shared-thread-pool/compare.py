"""在同一组负载下运行三种转发方案，核对到达情况并汇总资源开销。"""

import argparse
import asyncio
import csv
import ctypes
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess
import uuid

SCHEMES = ("original", "shared", "batched")
WARMUP = frozenset(range(-5, 0))
FORMAL = frozenset(range(1, 101))
EXPECTED_FIELDS = [b"update", b"demo", b"key", b"x" * 1024]
MIB = 1024 ** 2
KERNEL = ctypes.windll.kernel32
KERNEL.OpenProcess.restype = ctypes.c_void_p


def private_mib(handle):
    """读取 Windows 进程句柄 handle 对应的私有提交内存，返回 MiB。"""
    counters = (ctypes.c_size_t * 11)()
    if not ctypes.windll.psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), ctypes.sizeof(counters)):
        raise ctypes.WinError()
    return counters[9] / MIB


def decode_message(frame):
    """从 Ripple SYNC 帧 frame 读取并验证配置字段，返回消息 UUID 对应的实验编号。"""
    if frame[0] != 4:
        raise ValueError("Unexpected Ripple frame type")
    position = 1
    fields = []
    for _ in range(6):
        length = int.from_bytes(frame[position:position + 4], "big")
        position += 4
        fields.append(frame[position:position + length])
        position += length
    if fields[2:] != EXPECTED_FIELDS:
        raise ValueError("Unexpected message content")
    value = uuid.UUID(fields[1].decode()).int
    if value > 2 ** 63:
        value -= 2 ** 64
    if value not in WARMUP and value not in FORMAL:
        raise ValueError(f"Unexpected message UUID: {fields[1]!r}")
    return value


async def run_trial(scheme, targets, repeat):
    """运行 scheme 的第 repeat 轮实验，建立 targets 个接收端，返回本轮测量值。"""
    expected_warm = targets * len(WARMUP)
    expected_formal = targets * len(FORMAL)
    warm_received = set()
    formal_received = set()
    receive_errors = []
    warm_done = asyncio.Event()
    formal_done = asyncio.Event()
    sampling = None
    process = None
    handle = None
    servers = []

    async def receive(reader, writer):
        """用 reader 解码收到的帧，按 writer 对应的本地端口和消息 UUID 去重。"""
        port = writer.get_extra_info("sockname")[1]
        try:
            while True:
                length = int.from_bytes(await reader.readexactly(4), "big")
                if not 1 <= length <= 1024 * 1024:
                    raise ValueError(f"Invalid frame length: {length}")
                message_id = decode_message(await reader.readexactly(length))
                key = (port, message_id)
                received, ready, expected = ((warm_received, warm_done, expected_warm) if message_id < 0
                                            else (formal_received, formal_done, expected_formal))
                if key in received:
                    receive_errors.append(f"Duplicate delivery: {key}")
                received.add(key)
                if len(received) == expected:
                    ready.set()
        except asyncio.IncompleteReadError as error:
            if error.partial:
                receive_errors.append(f"Incomplete frame at port {port}: {error}")
        except ConnectionResetError:
            # Windows 有时用重置表示 Java 进程退出，消息是否缺失由集合核验。
            pass
        except Exception as error:
            receive_errors.append(f"{port}: {error}")
        finally:
            writer.close()

    async def read_marker(expected):
        """等待 Java 进程打印 expected 阶段标记，返回同一行的整数采样值。"""
        values = (await asyncio.wait_for(process.stdout.readline(), 30)).decode().split()
        if not values or values[0] != expected:
            raise RuntimeError(f"Expected {expected}, got {values!r}")
        return [int(value) for value in values[1:]]

    async def sample_private(samples):
        """以 5 ms 请求间隔采样当前 JVM 的私有提交内存，将结果追加到 samples。"""
        while True:
            samples.append(private_mib(handle))
            await asyncio.sleep(0.005)

    try:
        for _ in range(targets):
            servers.append(await asyncio.start_server(receive, "127.0.0.1", 0))
        ports = [str(server.sockets[0].getsockname()[1]) for server in servers]
        process = await asyncio.create_subprocess_exec(
            "java", "-Xms32m", "-Xmx192m", "-Dorg.slf4j.simpleLogger.defaultLogLevel=error",
            "CompareProbe", scheme, *ports, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
        handle = ctypes.c_void_p(KERNEL.OpenProcess(0x410, False, process.pid))
        if not handle:
            raise ctypes.WinError()

        await read_marker("WARM")
        await asyncio.wait_for(warm_done.wait(), 10)
        process.stdin.write(b"warm-ok\n")
        await read_marker("READY")
        private = [private_mib(handle)]
        sampling = asyncio.create_task(sample_private(private))
        process.stdin.write(b"go\n")

        await read_marker("SENT")
        await asyncio.wait_for(formal_done.wait(), 15)
        process.stdin.write(b"received-all\n")
        threads_before, peak, started, heap_before, heap_max, elapsed, cpu, tasks, workers = await read_marker("END")
        private.append(private_mib(handle))
        await stop_sampling(sampling)
        sampling = None
        if await asyncio.wait_for(process.wait(), 20) != 0:
            raise RuntimeError(f"Java probe exit code: {process.returncode}")

        # 进程退出后，等待已收到的数据完成解析，再核对所有端口与 UUID 的组合。
        for server in servers:
            server.close()
        await asyncio.wait_for(asyncio.gather(*(server.wait_closed() for server in servers)), 5)
        expected_keys = {(int(port), number) for port in ports for number in FORMAL}
        if formal_received != expected_keys or receive_errors:
            raise AssertionError(f"Delivery mismatch: missing={len(expected_keys - formal_received)}, "
                                 f"errors={receive_errors[:5]}")
        if cpu < 0:
            raise RuntimeError("Windows JVM did not provide process CPU time")
        expected_tasks = 100 * ((targets + 15) // 16 if scheme == "batched" else targets)
        if tasks != expected_tasks or (scheme != "original" and workers != 8):
            raise AssertionError(f"Unexpected task or worker count: {tasks=}, {workers=}")
        return dict(
            scheme=scheme, targets=targets, repeat=repeat, expected=expected_formal,
            received=len(formal_received), delivery_errors=len(receive_errors),
            threads_before=threads_before, threads_peak=peak, threads_started=started,
            shared_workers_created=workers if scheme != "original" else "",
            submitted_tasks=tasks, heap_before_mib=heap_before / MIB, heap_peak_mib=heap_max / MIB,
            private_before_mib=private[0], private_peak_mib=max(private), private_delta_mib=max(private) - private[0],
            elapsed_ms=elapsed / 1e6, cpu_ms=cpu / 1e6, private_samples=len(private))
    except Exception as error:
        raise RuntimeError(f"{scheme=}, {targets=}, {repeat=}: "
                           f"warm={len(warm_received)}/{expected_warm}, "
                           f"formal={len(formal_received)}/{expected_formal}, "
                           f"errors={receive_errors[:5]}") from error
    finally:
        if sampling is not None:
            await stop_sampling(sampling)
        if process is not None and process.returncode is None:
            process.kill()
            await process.wait()
        if handle:
            KERNEL.CloseHandle(handle)
        for server in servers:
            server.close()


async def stop_sampling(task):
    """停止异步采样任务 task，保留采样程序内部抛出的错误。"""
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


def append_trial(path, row):
    """将一轮结果 row 追加到 CSV 文件 path，以便中断时保留已完成的测量。"""
    with path.open("a", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, list(row))
        if not output.tell():
            writer.writeheader()
        writer.writerow(row)


def summarize(path, trials):
    """用 trials 中的逐轮数据计算每档中位数，写入 path 指定的 CSV。"""
    metrics = ("threads_peak", "threads_started", "submitted_tasks", "heap_peak_mib",
               "private_before_mib", "private_peak_mib", "private_delta_mib", "elapsed_ms", "cpu_ms")
    with path.open("w", newline="", encoding="utf-8") as output:
        fields = ["targets", "scheme", "repeats", "expected", "received", "delivery_errors", *metrics]
        writer = csv.DictWriter(output, fields)
        writer.writeheader()
        for count in sorted({row["targets"] for row in trials}):
            for scheme in SCHEMES:
                group = [row for row in trials if row["targets"] == count and row["scheme"] == scheme]
                writer.writerow(dict(targets=count, scheme=scheme, repeats=len(group),
                                     expected=sum(row["expected"] for row in group),
                                     received=sum(row["received"] for row in group),
                                     delivery_errors=sum(row["delivery_errors"] for row in group),
                                     **{key: round(median(row[key] for row in group), 3) for key in metrics}))


async def main():
    """依次运行各档位和方案，轮换方案顺序并保存原始数据与环境信息。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("repeat", type=int)
    parser.add_argument("targets", type=int, nargs="+")
    options = parser.parse_args()
    if options.repeat < 1 or len(set(options.targets)) != len(options.targets) or not all(
            1 <= count <= 200 for count in options.targets):
        parser.error("repeat must be positive and target counts must be distinct, between 1 and 200")
    version = subprocess.run(["java", "-version"], capture_output=True, text=True, check=True).stderr
    environment = dict(java=version, platform=platform.platform(), logical_cpus=os.cpu_count(),
                       repeats=options.repeat, targets=options.targets, warmup=5, messages=100,
                       payload_bytes=1024, netty_workers=4, forwarding_workers=8,
                       target_send_limit=256, chunk_size=16, heap_options=["-Xms32m", "-Xmx192m"])
    Path("environment.json").write_text(json.dumps(environment, indent=2), encoding="utf-8")
    trials = []
    for repeat in range(1, options.repeat + 1):
        for index, count in enumerate(options.targets):
            offset = (repeat + index - 1) % len(SCHEMES)
            for scheme in SCHEMES[offset:] + SCHEMES[:offset]:
                row = await run_trial(scheme, count, repeat)
                trials.append(row)
                append_trial(Path("trials.csv"), row)
                print(f"{count:3} {scheme:8} r{repeat}: threads={row['threads_peak']:3}, "
                      f"private={row['private_peak_mib']:.2f} MiB, cpu={row['cpu_ms']:.1f} ms, "
                      f"received={row['received']}/{row['expected']}", flush=True)
    assert len(trials) == options.repeat * len(options.targets) * len(SCHEMES)
    summarize(Path("summary.csv"), trials)


if __name__ == "__main__":
    asyncio.run(main())
