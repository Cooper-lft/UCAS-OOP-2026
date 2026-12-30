// ACK 锁基准测试。测量原锁、分段锁和动态锁在纯锁与 SQLite 实际写入负载下的资源占用。

package ripple.common.storage.sqlite;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import ripple.common.entity.UpdateMessage;

public final class AckBenchmark {
    private final Map<UUID, Object> legacy = new ConcurrentHashMap<>();
    private final AckLockPolicy policy;
    private volatile long[] results;

    /**
     * 为本轮创建指定的锁策略。
     *
     * @param mode B 表示原锁，D 表示动态锁，C 加数字表示对应段数的分段锁
     */
    private AckBenchmark(String mode) {
        policy = mode.equals("B") ? null : mode.equals("D") ? new AckLockManager()
                : new StripedAckLockPolicy(Integer.parseInt(mode.substring(1)));
    }

    /**
     * 模拟原锁表。为首次出现的 UUID 分配锁，之后一直保留映射。
     *
     * @param uuid 本次消息的唯一标识
     * @return 该 UUID 对应的锁对象
     */
    private synchronized Object legacyLock(UUID uuid) {
        if (!legacy.containsKey(uuid)) legacy.put(uuid, new Object());
        return legacy.get(uuid);
    }

    /**
     * 用选定的策略保护同一段临界区。
     *
     * @param uuid 本次操作的消息标识
     * @param input 参与计算的输入值
     * @return 计算结果
     * @throws InterruptedException 等待新策略的锁时被中断
     */
    private long runOperation(UUID uuid, long input) throws InterruptedException {
        if (policy == null) {
            synchronized (legacyLock(uuid)) {
                return mix(input);
            }
        }
        try (LockHandle ignored = policy.acquire(uuid)) {
            return mix(input);
        }
    }

    /**
     * 对输入做确定性的位运算，用于模拟临界区中的轻量计算。
     *
     * @param input 待处理的数值
     * @return 运算后的数值
     */
    private static long mix(long input) {
        return (input ^ (input >>> 13)) * 0x9e3779b97f4a7c15L;
    }

    /**
     * 并发执行一批纯锁操作并统计分配量和抽样耗时。
     *
     * @param pool 执行任务的线程池
     * @param threads 工作线程数
     * @param start 本批次的起始操作编号
     * @param operations 本批次的操作数
     * @param hot 是否将操作集中到 16 个 UUID
     * @return 依次为总分配字节数、P95 和 P99 纳秒耗时
     * @throws Exception 任务执行、等待或统计失败
     */
    private long[] batch(ExecutorService pool, int threads, long start, int operations, boolean hot) throws Exception {
        List<Future<long[]>> futures = new ArrayList<>();
        for (int worker = 0; worker < threads; worker++) {
            final int index = worker;
            futures.add(pool.submit(() -> {
                long[] samples = new long[(operations / threads + 256) / 256 + 1];
                int total = 0;
                long checksum = 0;
                int offset = 0;
                com.sun.management.ThreadMXBean bean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
                long id = Thread.currentThread().getId();
                long allocationStart = bean.getThreadAllocatedBytes(id);
                for (int at = index; at < operations; at += threads) {
                    long seq = start + at;
                    long key = hot ? (mix(seq) >>> 60) : seq;
                    UUID uuid = new UUID(2026, mix(key));
                    if ((offset++ & 255) == 0) {
                        long before = System.nanoTime();
                        checksum ^= runOperation(uuid, seq);
                        samples[total++] = System.nanoTime() - before;
                    } else {
                        checksum ^= runOperation(uuid, seq);
                    }
                }
                long[] result = new long[total + 2];
                result[0] = checksum;
                result[1] = bean.getThreadAllocatedBytes(id) - allocationStart;
                System.arraycopy(samples, 0, result, 2, total);
                return result;
            }));
        }
        List<Long> samples = new ArrayList<>();
        long allocated = 0;
        long[] checksums = new long[threads];
        for (int i = 0; i < threads; i++) {
            long[] result = futures.get(i).get(30, TimeUnit.SECONDS);
            checksums[i] = result[0];
            allocated += result[1];
            for (int j = 2; j < result.length; j++) samples.add(result[j]);
        }
        results = checksums;
        Collections.sort(samples);
        return new long[]{allocated, samples.get((int) Math.ceil(samples.size() * .95) - 1),
                samples.get((int) Math.ceil(samples.size() * .99) - 1)};
    }

    /**
     * 触发 GC 后输出一行测量数据并留出进程内存采样窗口。
     *
     * @param operations 已处理操作数
     * @param entries 剩余锁条目数
     * @param elapsed 本批操作耗时，单位为纳秒
     * @param timing 分配量和两组延迟分位数
     * @throws Exception 等待采样时被中断
     */
    private static void report(int operations, int entries, long elapsed, long[] timing) throws Exception {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(60);
        }
        long heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
        System.out.printf(Locale.ROOT, "%d,%d,%d,%d,%d,%d,%d,%d%n", operations, entries, heap,
                elapsed, timing[0], timing[1], timing[2], System.currentTimeMillis());
        System.out.flush();
        Thread.sleep(600);
    }

    /**
     * 读取 SQLite ACK 服务使用的锁条目数量。
     *
     * @param storage 正在测量的 SQLite 存储
     * @return 原锁 Map 或当前锁策略的条目数
     * @throws Exception 反射访问失败
     */
    private static int storageEntries(SqliteStorage storage) throws Exception {
        Field field = SqliteAckService.class.getDeclaredField("locks");
        field.setAccessible(true);
        Object locks = field.get(storage.getAckService());
        return locks instanceof Map ? ((Map<?, ?>) locks).size() : ((AckLockPolicy) locks).entryCount();
    }

    /**
     * 使用真实 SQLite 运行 ACK 初始化、确认记录与历史消息清理。
     *
     * @param maximum 更新次数上限
     * @throws Exception 数据库操作或采样失败
     */
    private static void storage(int maximum) throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        try {
            if (!storage.getItemService().newItem("benchmark", "key")) throw new AssertionError("item not created");
            report(0, storageEntries(storage), 0, new long[3]);
            for (int from = 0; from < maximum; from += 1000) {
                int to = Math.min(maximum, from + 1000);
                long start = System.nanoTime();
                for (int i = from; i < to; i++) {
                    UpdateMessage msg = new UpdateMessage("benchmark", "key", "value", new Date(1700000000000L + i), 1);
                    if (!storage.getMessageService().newMessage(msg)
                            || !storage.getAckService().initAck(msg.getUuid(), Collections.singletonList(1))
                            || !storage.getAckService().recordAck(msg.getUuid(), 1)) {
                        throw new AssertionError("failed ACK at " + i);
                    }
                }
                storage.getRecycleStrategy().recycle("benchmark", "key");
                if (storage.getAckService().getAllAcks().size() != Math.min(3, to)) throw new AssertionError("unexpected retained ACK count");
                report(to, storageEntries(storage), System.nanoTime() - start, new long[3]);
            }
        } finally {
            storage.close();
        }
    }

    /**
     * 选择锁策略及负载并执行实验。
     *
     * @param args 依次是锁策略、负载名与操作次数
     * @throws Exception 实验执行失败
     */
    public static void main(String[] args) throws Exception {
        String mode = args[0];
        String workload = args[1];
        int operations = Integer.parseInt(args[2]);
        System.out.println("operations,lock_count,heap_bytes,batch_ns,allocated_bytes,latency_p95_ns,latency_p99_ns,epoch_ms");
        if (workload.equals("sqlite")) {
            storage(operations);
            return;
        }
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            new AckBenchmark(mode).batch(pool, 4, 0, 50000, workload.equals("hot"));
            AckBenchmark benchmark = new AckBenchmark(mode);
            report(0, benchmark.count(), 0, new long[3]);
            for (int from = 0; from < operations; from += 100000) {
                int to = Math.min(operations, from + 100000);
                long begin = System.nanoTime();
                long[] timing = benchmark.batch(pool, 4, from, to - from, workload.equals("hot"));
                report(to, benchmark.count(), System.nanoTime() - begin, timing);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 查询当前策略的锁条目数量。
     *
     * @return 原锁 Map 或当前锁策略的条目数
     */
    private int count() {
        return policy == null ? legacy.size() : policy.entryCount();
    }
}
