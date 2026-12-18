// ACK 锁句柄。一次成功的加锁对应一个句柄，可用 try-with-resources 自动解锁。

package ripple.common.storage.sqlite;

import java.util.concurrent.locks.ReentrantLock;

final class LockHandle implements AutoCloseable {
    private final ReentrantLock lock;
    private final Thread owner;
    private final Runnable unregister;
    private boolean closed;

    /**
     * 记录本次申请使用的锁和申请线程。构造句柄本身不会加锁。
     *
     * @param lock 本次操作要获取的锁
     * @param unregister 解锁后取消登记的回调，分段锁传入 null
     */
    private LockHandle(ReentrantLock lock, Runnable unregister) {
        this.lock = lock;
        this.owner = Thread.currentThread();
        this.unregister = unregister;
    }

    /**
     * 以可中断的方式获取锁。获取失败时由调用方处理已做的登记。
     *
     * @param lock 实际用于互斥的锁
     * @param unregister 解锁后执行的回调，无需取消登记时传入 null
     * @return 与本次加锁对应的句柄
     * @throws InterruptedException 获取锁时线程被中断
     */
    static LockHandle acquire(ReentrantLock lock, Runnable unregister) throws InterruptedException {
        LockHandle handle = new LockHandle(lock, unregister);
        lock.lockInterruptibly();
        return handle;
    }

    /**
     * 先解锁，再调用回调取消登记。同一线程重复关闭时只释放一次。
     *
     * @throws IllegalMonitorStateException 其他线程尝试关闭此句柄
     */
    @Override
    public void close() {
        if (Thread.currentThread() != owner) {
            throw new IllegalMonitorStateException("ACK lock must be released by its owner");
        }
        if (closed) return;
        lock.unlock();
        closed = true;
        if (unregister != null) unregister.run();
    }
}
