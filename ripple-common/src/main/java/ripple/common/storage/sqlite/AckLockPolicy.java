// ACK 锁策略接口。让 ACK 服务以相同的方式使用动态锁和分段锁。

package ripple.common.storage.sqlite;

import java.util.UUID;

interface AckLockPolicy {
    /**
     * 为一次 ACK 操作申请锁。同一策略实例中，相同 UUID 的操作使用同一把锁。
     *
     * @param uuid 要操作的消息 UUID
     * @return 获得锁后返回的句柄，调用方应在操作结束时关闭它
     * @throws InterruptedException 获取锁时线程被中断
     */
    LockHandle acquire(UUID uuid) throws InterruptedException;

    /**
     * 查看当前策略保留了多少个锁条目。
     *
     * @return 动态策略的锁表大小或分段策略的固定锁数
     */
    int entryCount();
}
