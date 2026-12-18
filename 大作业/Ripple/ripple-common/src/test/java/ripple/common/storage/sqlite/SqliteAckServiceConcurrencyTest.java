// ACK 服务并发测试。检查多个线程更新同一条 SQLite 记录时是否遗漏确认信息。

package ripple.common.storage.sqlite;

import org.junit.Test;
import ripple.common.entity.UpdateMessage;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.Assert.*;

public class SqliteAckServiceConcurrencyTest {
    /** 检查初始化、记录和删除 ACK 时传入空 UUID 仍会抛出空指针异常。 */
    @Test
    public void nullWriterUuidRetainsTheExistingArgumentContract() {
        SqliteAckService service = new SqliteAckService(null, new AckLockManager());
        assertThrows(NullPointerException.class, () -> service.initAck(null, java.util.Collections.singletonList(1)));
        assertThrows(NullPointerException.class, () -> service.recordAck(null, 1));
        assertThrows(NullPointerException.class, () -> service.removeAck(null));
    }

    /**
     * 分别用动态锁和分段锁测试并发更新，检查所有节点的确认信息是否保留。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void concurrentReadModifyWritePreservesAllAcknowledgements() throws Exception {
        verifyAllAcknowledgements(new AckLockManager());
        verifyAllAcknowledgements(new StripedAckLockPolicy(64));
    }

    /**
     * 让多个线程向同一条 ACK 记录写入各自的节点编号，再核对确认集合和锁数量。
     *
     * @param policy 本次测试使用的锁策略
     * @throws Exception 测试准备或执行过程中发生异常
     */
    private void verifyAllAcknowledgements(AckLockPolicy policy) throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            UUID uuid = seedMessage(storage);
            SqliteAckService service = new SqliteAckService(storage, policy);
            List<Integer> nodes = new ArrayList<>();
            for (int i = 0; i < 32; i++) nodes.add(i);
            assertTrue(service.initAck(uuid, nodes));
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> results = new ArrayList<>();
            for (Integer id : nodes) {
                results.add(pool.submit(() -> {
                    start.await();
                    return service.recordAck(uuid, id);
                }));
            }
            start.countDown();
            for (Future<Boolean> result : results) assertTrue(result.get(10, TimeUnit.SECONDS));
            assertEquals(new HashSet<>(nodes), service.getAck(uuid).getAckNodes());
            assertTrue(service.removeAck(uuid));
            assertFalse(service.removeAck(uuid));
            assertNull(service.getAck(uuid));
            assertEquals(policy instanceof AckLockManager ? 0 : 64, policy.entryCount());
        } finally {
            pool.shutdownNow();
            try {
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            } finally {
                storage.close();
            }
        }
    }

    /** 检查 SQL 执行失败或找不到记录时，动态锁表中没有残留条目。 */
    @Test
    public void failedSqlAndMissingRecordLeaveNoDynamicEntries() {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        AckLockManager locks = new AckLockManager();
        SqliteAckService service = new SqliteAckService(storage, locks);
        try {
            assertFalse(service.removeAck(new UUID(1, 7)));
            assertEquals(0, locks.entryCount());
            UUID uuid = seedMessage(storage);
            assertTrue(service.initAck(uuid, java.util.Collections.singletonList(1)));
            assertFalse(service.initAck(uuid, java.util.Collections.singletonList(1)));
            assertEquals(0, locks.entryCount());
        } finally {
            storage.close();
        }
    }

    /**
     * 检查等待锁时被中断的调用会恢复中断标志，并保持原有 ACK 记录不变。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test
    public void interruptedServiceCallRestoresFlagAndLeavesRecordUntouched() throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        AckLockManager locks = new AckLockManager();
        SqliteAckService service = new SqliteAckService(storage, locks);
        try {
            UUID uuid = seedMessage(storage);
            assertTrue(service.initAck(uuid, java.util.Collections.singletonList(1)));
            try (LockHandle owner = locks.acquire(uuid)) {
                FutureTask<Boolean> update = new FutureTask<>(() -> {
                    assertFalse(service.recordAck(uuid, 1));
                    return Thread.currentThread().isInterrupted();
                });
                Thread waiter = new Thread(update);
                waiter.setDaemon(true);
                waiter.start();
                try {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (LockSupport.getBlocker(waiter) == null && !update.isDone() && System.nanoTime() < deadline) {
                        TimeUnit.MILLISECONDS.sleep(1);
                    }
                    assertNotNull("service call reached the lock wait", LockSupport.getBlocker(waiter));
                } finally {
                    waiter.interrupt();
                }
                assertTrue(update.get(5, TimeUnit.SECONDS));
                assertTrue(service.getAck(uuid).getAckNodes().isEmpty());
                assertEquals(1, locks.entryCount());
            }
            assertEquals(0, locks.entryCount());
        } finally {
            storage.close();
        }
    }

    /**
     * 写入一条供 ACK 测试关联的更新消息。
     *
     * @param storage 测试使用的 SQLite 存储实例
     * @return 写入消息的 UUID
     */
    private UUID seedMessage(SqliteStorage storage) {
        assertTrue(storage.getItemService().newItem("ack-test", "key"));
        UpdateMessage message = new UpdateMessage("ack-test", "key", "value", new Date(), 1);
        assertTrue(storage.getMessageService().newMessage(message));
        return message.getUuid();
    }
}
