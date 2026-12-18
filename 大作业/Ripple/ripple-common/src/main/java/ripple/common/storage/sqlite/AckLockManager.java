// ACK 动态锁管理器。按消息 UUID 登记用锁请求，最后一个请求结束后移除对应的锁条目。

package ripple.common.storage.sqlite;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

final class AckLockManager implements AckLockPolicy {
    private final ConcurrentHashMap<UUID, LockEntry> entries = new ConcurrentHashMap<>();

    /** 同一 UUID 的请求共用一把锁。users 包括已登记但还没有拿到锁的请求。 */
    private static final class LockEntry {
        final ReentrantLock lock = new ReentrantLock();
        // Accessed only in compute callbacks for this UUID. Includes waiters.
        int users;
    }

    /**
     * 先按 UUID 原子地登记一次请求，再到 compute 外等待锁。等待被中断时撤销本次登记。
     *
     * @param uuid 要操作的消息 UUID
     * @return 已获得锁的句柄，使用后须由当前线程关闭
     * @throws InterruptedException 当前线程在获取锁前或等待时被中断
     */
    @Override
    public LockHandle acquire(UUID uuid) throws InterruptedException {
        LockEntry entry = entries.compute(uuid, (key, current) -> {
            LockEntry registered = current == null ? new LockEntry() : current;
            registered.users++;
            return registered;
        });

        boolean acquired = false;
        try {
            LockHandle handle = LockHandle.acquire(entry.lock, () -> unregister(uuid, entry));
            acquired = true;
            return handle;
        } finally {
            if (!acquired) unregister(uuid, entry);
        }
    }

    /**
     * 在同一次 compute 中减少计数并判断是否移除条目，避免误删其他线程正在使用的锁。
     *
     * @param uuid 登记时使用的消息 UUID
     * @param entry 本次请求登记的锁条目
     * @throws IllegalStateException 条目不匹配或没有可取消的登记
     */
    private void unregister(UUID uuid, LockEntry entry) {
        entries.compute(uuid, (key, current) -> {
            if (current != entry || entry.users <= 0) {
                throw new IllegalStateException("ACK lock registration does not match the current entry");
            }
            return --entry.users == 0 ? null : entry;
        });
    }

    /**
     * 查看当前锁表的大小。
     *
     * @return 仍有请求登记的 UUID 数量，包括正在等待锁的请求所对应的 UUID
     */
    @Override
    public int entryCount() {
        return entries.size();
    }
}
