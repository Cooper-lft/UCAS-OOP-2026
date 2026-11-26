package ripple.common.storage.sqlite;

import java.util.concurrent.locks.ReentrantLock;

final class LockHandle implements AutoCloseable {
    private final ReentrantLock lock;
    private final Thread owner;
    private final Runnable unregister;
    private boolean closed;

    private LockHandle(ReentrantLock lock, Runnable unregister) {
        this.lock = lock;
        this.owner = Thread.currentThread();
        this.unregister = unregister;
    }

    static LockHandle acquire(ReentrantLock lock, Runnable unregister) throws InterruptedException {
        LockHandle handle = new LockHandle(lock, unregister);
        lock.lockInterruptibly();
        return handle;
    }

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
