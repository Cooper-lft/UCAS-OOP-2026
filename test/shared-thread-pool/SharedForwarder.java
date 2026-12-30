// 消息转发资源对照实验。复用固定数量的工作线程，可按单个目标或一组目标提交任务。

import ripple.client.RippleClient;
import ripple.client.helper.Api;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.ClientMetadata;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class SharedForwarder implements AutoCloseable {
    private final ThreadPoolExecutor executor;
    private final Semaphore capacity;
    private final int batchSize;
    private final AtomicInteger workers = new AtomicInteger();
    private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
    private long submitted;

    /**
     * 创建本轮使用的共享线程池，预先启动固定数量的工作线程。
     *
     * @param workerCount 工作线程数
     * @param limit 尚未完成提交给 Netty 的目标发送次数上限
     * @param batchSize 一个工作任务处理的最多目标数，取 1 时每个目标单独提交
     */
    SharedForwarder(int workerCount, int limit, int batchSize) {
        if (workerCount < 1 || batchSize < 1 || batchSize > limit) {
            throw new IllegalArgumentException("Invalid forwarding limits");
        }
        this.capacity = new Semaphore(limit);
        this.batchSize = batchSize;
        ThreadFactory platformThreads = Executors.defaultThreadFactory();
        this.executor = new ThreadPoolExecutor(workerCount, workerCount, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(limit), task -> {
                    Thread thread = platformThreads.newThread(task);
                    thread.setName("forward-worker-" + workers.incrementAndGet());
                    return thread;
                });
        executor.prestartAllCoreThreads();
    }

    /**
     * 从实验驱动线程提交转发任务。每段任务只保存列表引用和下标范围。
     *
     * @param client 实际发出 Ripple 消息的客户端
     * @param targets 已缓存且在这轮实验中固定的目标列表
     * @param message 要转发的更新消息
     * @throws InterruptedException 等待可用名额时收到中断
     */
    void forward(RippleClient client, List<ClientMetadata> targets, AbstractMessage message)
            throws InterruptedException {
        for (int from = 0; from < targets.size(); from += batchSize) {
            int start = from;
            int end = Math.min(start + batchSize, targets.size());
            int count = end - start;
            // 两种实现都按目标次数收费。容量满时只暂停实验驱动线程。
            capacity.acquire(count);
            try {
                executor.execute(() -> sendRange(client, targets, message, start, end));
                submitted++;
            } catch (RuntimeException ex) {
                capacity.release(count);
                throw ex;
            }
        }
    }

    /**
     * 转发下标范围内的各个目标，结束时归还本任务占用的名额。
     *
     * @param client 执行真实网络发送的 Ripple 客户端
     * @param targets 本轮的目标列表
     * @param message 要转发的更新消息
     * @param from 起始下标，包含该位置
     * @param end 结束下标，排除该位置
     */
    private void sendRange(RippleClient client, List<ClientMetadata> targets, AbstractMessage message,
                           int from, int end) {
        try {
            for (int index = from; index < end; index++) {
                try {
                    Api.syncAsync(client.findOrConnectToClient(targets.get(index)), message);
                } catch (RuntimeException ex) {
                    failure.compareAndSet(null, ex);
                }
            }
        } finally {
            // syncAsync 返回时已调用异步写入，远端收包由接收端另行核验。
            capacity.release(end - from);
        }
    }

    /**
     * 返回已成功提交给执行器的任务数，由提交任务的同一实验线程读取。
     *
     * @return 包含预热任务的累计数量
     */
    long submittedTasks() {
        return submitted;
    }

    /**
     * 返回本轮已创建的工作线程数量。
     *
     * @return 包含预热前创建的工作线程总数
     */
    int createdWorkers() {
        return workers.get();
    }

    /**
     * 等待已提交任务结束，关闭线程池，并将工作线程中的异常交给实验驱动。
     *
     * @throws InterruptedException 等待退出时收到中断
     */
    @Override
    public void close() throws InterruptedException {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                throw new IllegalStateException("Forwarding executor did not terminate");
            }
        } catch (InterruptedException ex) {
            executor.shutdownNow();
            throw ex;
        }
        RuntimeException firstFailure = failure.get();
        if (firstFailure != null) {
            throw new IllegalStateException("Forwarding task failed", firstFailure);
        }
    }
}
