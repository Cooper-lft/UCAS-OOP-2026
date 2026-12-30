// 转发名单管理器：查找名单、请求名单、保存等待中的消息. 负责客户端转发子系统内部的发送调度、在途名额和执行器关闭。

package ripple.client.core;

import io.netty.channel.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ripple.client.helper.Api;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.ClientMetadata;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

final class ForwardingExecutor implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ForwardingExecutor.class);
    private final Function<ClientMetadata, Channel> connect;
    private final Semaphore capacity;
    private final ThreadPoolExecutor pool;
    private final boolean legacy;

    /**
     * 配置客户端专用的发送执行器，首次提交任务时开始创建工作线程。
     *
     * @param connect 获取或建立目标连接的方法
     * @param workers 工作线程数量上限
     * @param limit 等待队列的消息数上限，同时作为未完成目标发送的独立上限
     * @param legacy 为真时使用原线程池策略进行对照
     */
    ForwardingExecutor(Function<ClientMetadata, Channel> connect, int workers, int limit, boolean legacy) {
        if (workers < 1 || limit < 1) {
            throw new IllegalArgumentException("Forwarding workers and capacity must be positive");
        }
        this.connect = connect;
        this.legacy = legacy;
        this.capacity = new Semaphore(limit);
        this.pool = legacy ? null : new ThreadPoolExecutor(workers, workers, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(limit), task -> new Thread(task, "ripple-forward"));
    }

    /**
     * 每条消息提交一个任务。队列已满时立即返回，不阻塞网络事件线程。
     * 外观对象串行执行提交与关闭状态变更。
     *
     * @param targets 本次转发的所有目标
     * @param message 需要转发的更新消息
     * @return 提交成功时返回 true
     */
    boolean submit(List<ClientMetadata> targets, AbstractMessage message) {
        if (targets.isEmpty()) {
            return true;
        }
        if (legacy) {
            ExecutorService executor = Executors.newFixedThreadPool(targets.size());
            try {
                for (ClientMetadata target : targets) {
                    executor.execute(() -> send(target, message));
                }
            } finally {
                executor.shutdown();
            }
            return true;
        }
        try {
            pool.execute(() -> sendToTargets(targets, message));
            return true;
        } catch (RejectedExecutionException rejected) {
            LOGGER.warn("Forwarding rejected: queue full or closed, message={}, targets={}",
                    message.getUuid(), targets.size());
            return false;
        }
    }

    /**
     * 工作线程逐个申请发送名额。名额由 send 在连接失败或异步写入完成后归还。
     *
     * @param targets 本条消息的转发目标
     * @param message 需要转发的更新
     */
    private void sendToTargets(List<ClientMetadata> targets, AbstractMessage message) {
        for (ClientMetadata target : targets) {
            try {
                capacity.acquire();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                LOGGER.warn("Forwarding interrupted, message={}", message.getUuid());
                return;
            }
            send(target, message);
        }
    }

    /**
     * 使用现有的 Ripple 网络接口向一个目标发送，结束时归还本地发送名额。
     *
     * @param target 接收更新的客户端
     * @param message 需要转发的更新
     */
    private void send(ClientMetadata target, AbstractMessage message) {
        try {
            Channel channel = connect.apply(target);
            if (channel == null || !channel.isActive()) {
                throw new IllegalStateException("Target channel is inactive");
            }
            Api.syncAsync(channel, message).addListener(future -> {
                if (!legacy) {
                    capacity.release();
                }
                if (!future.isSuccess()) {
                    LOGGER.warn("Forwarding write failed: message={}, target={}",
                            message.getUuid(), target, future.cause());
                }
            });
        } catch (RuntimeException failure) {
            if (!legacy) {
                capacity.release();
            }
            LOGGER.warn("Forwarding failed: message={}, target={}", message.getUuid(), target, failure);
        }
    }

    /** 停止线程池，最多等待五秒让已提交的发送任务退出。 */
    @Override
    public void close() {
        if (pool == null) {
            return;
        }
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("Forwarding shutdown interrupted workers and cancelled {} queued jobs", pool.shutdownNow().size());
            }
        } catch (InterruptedException interrupted) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
