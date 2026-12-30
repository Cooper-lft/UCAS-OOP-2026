// 转发任务执行器：管理线程池、任务队列、发送名额和消息发送. 管理客户端转发目标列表的读取、请求与等待消息清理。仅供转发子系统内部使用。

package ripple.client.core;

import io.netty.channel.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ripple.client.helper.Api;
import ripple.common.ClientListCache;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.ClientMetadata;

import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class ForwardingTargetLists {
    private static final Logger LOGGER = LoggerFactory.getLogger(ForwardingTargetLists.class);
    private static final int LIST_TIMEOUT_SECONDS = 5;
    private static final int MAX_PENDING_MESSAGES = 256;

    private final Supplier<ClientListCache> cache;
    private final Supplier<Map<String, Queue<AbstractMessage>>> pendingMessages;
    private int pendingCount;

    /**
     * 接收原有客户端缓存及等待队列的访问方式。
     *
     * @param cache 返回当前客户端列表缓存
     * @param pendingMessages 返回当前尚未获得列表的消息队列映射
     */
    ForwardingTargetLists(Supplier<ClientListCache> cache,
                          Supplier<Map<String, Queue<AbstractMessage>>> pendingMessages) {
        this.cache = cache;
        this.pendingMessages = pendingMessages;
    }

    /**
     * 根据列表标识查找本地缓存。
     *
     * @param signature 目标列表标识
     * @return 已缓存的目标列表，缓存未命中时返回 null
     */
    synchronized List<ClientMetadata> find(String signature) {
        return cache.get().get(signature);
    }

    /**
     * 登记等待消息。同一列表已有查询时复用该查询，否则发起新请求并设置超时。
     *
     * @param origin 发来转发请求的服务器连接
     * @param signature 要查询的目标列表标识
     * @param message 等待该列表的更新消息
     * @return 成功登记时返回 true
     */
    synchronized boolean awaitList(Channel origin, String signature, AbstractMessage message) {
        if (pendingCount >= MAX_PENDING_MESSAGES) {
            LOGGER.warn("Forwarding rejected: too many messages waiting for a target list, message={}", message.getUuid());
            return false;
        }
        Map<String, Queue<AbstractMessage>> pending = pendingMessages.get();
        Queue<AbstractMessage> request = pending.get(signature);
        if (request != null) {
            request.add(message);
            pendingCount++;
            return true;
        }
        Queue<AbstractMessage> expected = new ConcurrentLinkedQueue<>();
        expected.add(message);
        pending.put(signature, expected);
        pendingCount++;
        try {
            origin.eventLoop().schedule(() -> discard(signature, expected, "target list timeout"),
                    LIST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Api.getClientListAsync(origin, signature).addListener(future -> {
                if (!future.isSuccess()) {
                    discard(signature, expected, "target list request failed");
                }
            });
            return true;
        } catch (RuntimeException failure) {
            discard(signature, expected, "could not send target list request");
            return false;
        }
    }

    /**
     * 缓存服务器返回的列表并取出关联的等待消息。
     *
     * @param signature 已返回的目标列表标识
     * @param targets 该列表的客户端信息
     * @return 已脱离等待映射的队列。没有等待者时返回 null
     */
    synchronized Queue<AbstractMessage> resolve(String signature, List<ClientMetadata> targets) {
        cache.get().put(signature, targets);
        Queue<AbstractMessage> ready = pendingMessages.get().remove(signature);
        if (ready != null) {
            pendingCount -= ready.size();
        }
        return ready;
    }

    /**
     * 清理本次超时或失败的查询。旧查询的回调只能移除自己创建的队列。
     *
     * @param signature 查询的列表标识
     * @param expected 本次查询登记的等待队列
     * @param reason 写入日志的清理原因
     */
    private synchronized void discard(String signature, Queue<AbstractMessage> expected, String reason) {
        if (pendingMessages.get().remove(signature, expected)) {
            pendingCount -= expected.size();
            LOGGER.warn("Forwarding failed: {}, signature={}, messages={}", reason, signature, expected.size());
            expected.clear();
        }
    }

    /** 客户端关闭时丢弃尚未取得目标列表的消息并记录数量。 */
    synchronized void clear() {
        if (pendingCount != 0) {
            LOGGER.warn("Client stopped with {} messages waiting for target lists", pendingCount);
        }
        pendingMessages.get().clear();
        pendingCount = 0;
    }
}
