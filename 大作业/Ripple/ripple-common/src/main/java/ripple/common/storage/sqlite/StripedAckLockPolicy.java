// 分段锁对照方案。预先创建固定数量的锁，按 UUID 的哈希值选择其中一把。

package ripple.common.storage.sqlite;

import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

final class StripedAckLockPolicy implements AckLockPolicy {
    private final ReentrantLock[] stripes;

    /**
     * 一次性创建所有分段锁，后续请求复用这些锁。
     *
     * @param stripeCount 分段数量，也就是固定的锁数量
     * @throws IllegalArgumentException 分段数量小于 1
     */
    StripedAckLockPolicy(int stripeCount) {
        if (stripeCount < 1) throw new IllegalArgumentException("ACK lock stripe count must be positive");
        stripes = new ReentrantLock[stripeCount];
        for (int i = 0; i < stripes.length; i++) stripes[i] = new ReentrantLock();
    }

    /**
     * 按 UUID 选择并获取一把锁。不同 UUID 落在同一段时也需要互相等待。
     *
     * @param uuid 要操作的消息 UUID
     * @return 用于释放所选分段锁的句柄
     * @throws InterruptedException 获取锁时线程被中断
     */
    @Override
    public LockHandle acquire(UUID uuid) throws InterruptedException {
        int index = Math.floorMod(uuid.hashCode(), stripes.length);
        return LockHandle.acquire(stripes[index], null);
    }

    /**
     * 查看预先分配的锁数量。
     *
     * @return 构造时指定的分段数，与当前请求数量无关
     */
    @Override
    public int entryCount() {
        return stripes.length;
    }
}
