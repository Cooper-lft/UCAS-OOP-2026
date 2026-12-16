// ACK 锁管理测试。检查互斥、等待中断、锁条目回收和分段锁冲突。

package ripple.common.storage.sqlite;

import org.junit.Test;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.junit.Assert.*;

public class AckLockManagerTest {
    private static final UUID KEY = new UUID(1, 1);

    /**
     * 检查最后一次使用结束后条目被移除，重复关闭句柄不会再次减少计数。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void releasesEntriesAfterUseAndHandlesRepeatedClose() throws Exception {
        AckLockManager manager = new AckLockManager();
        LockHandle outer = manager.acquire(KEY);
        try (LockHandle inner = manager.acquire(KEY)) {
            outer.close();
            outer.close();
            assertEquals(1, manager.entryCount());
        } finally {
            outer.close();
        }
        assertEquals(0, manager.entryCount());
        for (int i = 0; i < 10000; i++) {
            try (LockHandle ignored = manager.acquire(new UUID(5, i))) {
                assertEquals(1, manager.entryCount());
            }
        }
        assertEquals(0, manager.entryCount());
    }

    /**
     * 检查已有线程排队时，新来的线程不能通过另一把锁同时进入临界区。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void waiterRetainsSameLockWhenAThirdThreadArrives() throws Exception {
        verifyWaiterInterleaving(new AckLockManager());
    }

    /**
     * 安排三个线程依次申请同一把锁，检查后两个线程是否使用同一个同步对象，并验证最终回收。
     *
     * @param policy 待验证的动态锁策略
     * @throws Exception 测试准备或执行过程中发生异常
     */
    static void verifyWaiterInterleaving(AckLockPolicy policy) throws Exception {
        CountDownLatch bInside = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        AtomicInteger inside = new AtomicInteger();
        LockHandle first = policy.acquire(KEY);
        FutureTask<Void> b = new FutureTask<>(() -> {
            try (LockHandle ignored = policy.acquire(KEY)) {
                inside.incrementAndGet();
                bInside.countDown();
                try {
                    assertTrue(releaseB.await(10, TimeUnit.SECONDS));
                } finally {
                    inside.decrementAndGet();
                }
            }
            return null;
        });
        FutureTask<Void> c = new FutureTask<>(() -> {
            try (LockHandle ignored = policy.acquire(KEY)) {
                assertEquals("same UUID entered twice", 0, inside.get());
            }
            return null;
        });
        Thread second = start(b);
        Thread third = null;
        try {
            Object originalBlocker = awaitBlocker(second, b);
            first.close();
            assertTrue(bInside.await(5, TimeUnit.SECONDS));
            third = start(c);
            assertSame("third thread must wait on the original lock", originalBlocker, awaitBlocker(third, c));
        } finally {
            releaseB.countDown();
            first.close();
            second.join(5000);
            if (third != null) third.join(5000);
        }
        b.get(5, TimeUnit.SECONDS);
        c.get(5, TimeUnit.SECONDS);
        assertEquals(0, policy.entryCount());
    }

    /**
     * 检查一个 UUID 被锁住时，另一个 UUID 的操作仍可进入临界区。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void independentUuidEntersWhileFirstIsHeld() throws Exception {
        AckLockManager manager = new AckLockManager();
        try (LockHandle ignored = manager.acquire(KEY)) {
            FutureTask<Void> other = new FutureTask<>(() -> {
                try (LockHandle handle = manager.acquire(new UUID(1, 2))) {
                    assertEquals(2, manager.entryCount());
                }
                return null;
            });
            start(other);
            other.get(5, TimeUnit.SECONDS);
            assertEquals(1, manager.entryCount());
        }
        assertEquals(0, manager.entryCount());
    }

    /**
     * 检查等待者中断只撤销自己的登记，其他线程也不能代替持锁线程解锁。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void interruptedWaiterAndWrongThreadCannotReleaseOwnersLock() throws Exception {
        AckLockManager manager = new AckLockManager();
        try (LockHandle owner = manager.acquire(KEY)) {
            FutureTask<Void> waiting = new FutureTask<>(() -> {
                try {
                    owner.close();
                    fail("another thread closed the owner's handle");
                } catch (IllegalMonitorStateException expected) {
                    // The owner can still close the handle.
                }
                try (LockHandle ignored = manager.acquire(KEY)) {
                    fail("interrupted waiter acquired the lock");
                } catch (InterruptedException expected) {
                    // Only the waiter registration is cancelled.
                }
                return null;
            });
            Thread waiter = start(waiting);
            try {
                awaitBlocker(waiter, waiting);
            } finally {
                waiter.interrupt();
            }
            waiting.get(5, TimeUnit.SECONDS);
            assertEquals(1, manager.entryCount());
        }
        assertEquals(0, manager.entryCount());
    }

    /**
     * 让两个 UUID 共用一个分段，检查它们互斥执行且锁数量不变。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void stripedPolicyHasFixedCountAndSerializesCollisions() throws Exception {
        StripedAckLockPolicy stripes = new StripedAckLockPolicy(1);
        try (LockHandle locked = stripes.acquire(KEY)) {
            FutureTask<Void> collision = new FutureTask<>(() -> {
                try (LockHandle ignored = stripes.acquire(new UUID(1, 2))) {
                    assertEquals(1, stripes.entryCount());
                }
                return null;
            });
            Thread thread = start(collision);
            try {
                awaitBlocker(thread, collision);
            } finally {
                locked.close();
            }
            collision.get(5, TimeUnit.SECONDS);
        }
        assertEquals(1, stripes.entryCount());
    }

    /**
     * 在新的守护线程中执行测试任务。
     *
     * @param task 要在后台执行的任务
     * @return 已经启动的线程
     */
    private static Thread start(FutureTask<Void> task) {
        Thread thread = new Thread(task);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    /**
     * 等待线程进入等待状态，取得阻塞它的对象，用于比较两个线程是否在等同一把锁。
     *
     * @param thread 需要观察的线程
     * @param task 该线程执行的任务，用于检查它是否提前结束
     * @return 线程等待的阻塞对象
     * @throws Exception 测试准备或执行过程中发生异常
     */
    private static Object awaitBlocker(Thread thread, FutureTask<Void> task) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            if (task.isDone()) {
                task.get();
                fail("thread finished instead of waiting for the lock");
            }
            Object blocker = LockSupport.getBlocker(thread);
            if (blocker != null && thread.getState() == Thread.State.WAITING) return blocker;
            TimeUnit.MILLISECONDS.sleep(1);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("thread did not reach lock wait");
    }
}
