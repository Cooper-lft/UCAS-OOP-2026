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
    @Test
    public void nullWriterUuidRetainsTheExistingArgumentContract() {
        SqliteAckService service = new SqliteAckService(null, new AckLockManager());
        assertThrows(NullPointerException.class, () -> service.initAck(null, java.util.Collections.singletonList(1)));
        assertThrows(NullPointerException.class, () -> service.recordAck(null, 1));
        assertThrows(NullPointerException.class, () -> service.removeAck(null));
    }

    @Test
    public void concurrentReadModifyWritePreservesAllAcknowledgements() throws Exception {
        verifyAllAcknowledgements(new AckLockManager());
        verifyAllAcknowledgements(new StripedAckLockPolicy(64));
    }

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

    private UUID seedMessage(SqliteStorage storage) {
        assertTrue(storage.getItemService().newItem("ack-test", "key"));
        UpdateMessage message = new UpdateMessage("ack-test", "key", "value", new Date(), 1);
        assertTrue(storage.getMessageService().newMessage(message));
        return message.getUuid();
    }
}
