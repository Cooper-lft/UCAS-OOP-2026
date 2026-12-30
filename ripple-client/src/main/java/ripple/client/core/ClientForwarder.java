// 客户端client转发器：统一接收转发请求，协调整个流程. 客户端转发子系统的外观。处理器通过此入口提交消息或交付目标列表。

package ripple.client.core;

import io.netty.channel.Channel;
import ripple.client.RippleClient;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.ClientMetadata;

import java.util.List;
import java.util.Queue;

/** 协调目标列表管理和发送调度，由 RippleClient 管理生命周期。 */
public final class ClientForwarder implements AutoCloseable {
    private final ForwardingTargetLists targetLists;
    private final ForwardingExecutor executor;
    private boolean closed;

    /**
     * 创建一个客户端专用的转发入口，并装配目标列表与发送两个内部对象。
     *
     * @param client 提供原有列表缓存、等待队列和连接方法的客户端
     * @param workers 工作线程数量上限
     * @param limit 尚未完成本地网络写入的目标发送次数上限
     * @param legacy 为真时保留每轮新建线程池的行为，供实验对照
     */
    public ClientForwarder(RippleClient client, int workers, int limit, boolean legacy) {
        this.targetLists = new ForwardingTargetLists(client::getClientListCache, client::getPendingMessages);
        this.executor = new ForwardingExecutor(client::findOrConnectToClient, workers, limit, legacy);
    }

    /**
     * 接收配置更新。已有目标列表时提交发送，否则登记消息并请求列表。
     *
     * @param origin 发来转发请求的服务器连接
     * @param signature 转发目标列表标识
     * @param message 本次配置更新
     * @return 提交发送或进入列表等待队列时返回 true
     */
    public synchronized boolean forward(Channel origin, String signature, AbstractMessage message) {
        if (closed) {
            return false;
        }
        // 与列表响应共用同一把锁，避免查询未命中后、消息登记前处理了响应。
        List<ClientMetadata> targets = targetLists.find(signature);
        return targets == null ? targetLists.awaitList(origin, signature, message) : executor.submit(targets, message);
    }

    /**
     * 接收服务器返回的目标列表，提交此前等待该列表的更新。
     *
     * @param signature 服务器返回的目标列表标识
     * @param targets 服务器返回的转发目标
     */
    public synchronized void onTargetList(String signature, List<ClientMetadata> targets) {
        if (closed) {
            return;
        }
        Queue<AbstractMessage> ready = targetLists.resolve(signature, targets);
        if (ready == null) {
            return;
        }
        AbstractMessage message;
        while ((message = ready.poll()) != null) {
            executor.submit(targets, message);
        }
    }

    /**
     * 查询该转发入口是否已停止接收新操作，供客户端启动流程判断。
     *
     * @return 已关闭时返回 true
     */
    public synchronized boolean isClosed() {
        return closed;
    }

    /**
     * 停止接收转发请求、清理等待目标列表的消息，再关闭发送执行器。
     * 调用方应在客户端停止网络线程前执行此方法。
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            targetLists.clear();
        }
        // 等发送任务结束时不占用外观对象的锁，使新请求可以立即得知服务已关闭。
        executor.close();
    }
}
