// SQLite 资源生命周期测试。通过真实驱动检查各项操作结束后是否仍有未关闭的语句。

package ripple.common.storage.sqlite;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.sqlite.SQLiteConnection;
import org.sqlite.core.DB;
import ripple.common.entity.*;

import java.lang.reflect.Field;
import java.sql.PreparedStatement;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.Assert.*;

/** Real-driver regressions: removing a statement close must leave a handle and fail. */
public class SqliteResourceLifecycleTest {
    private SqliteStorage storage;

    /** 为每个测试创建独立的内存数据库。 */
    /** 测试结束后关闭存储实例，释放数据库连接。 */
    @Before public void open() { storage = new SqliteStorage(":memory:", 10); }
    @After public void close() { storage.close(); }

    /**
     * 检查驱动登记的未关闭语句数是否为零。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    private void assertReleased() throws Exception {
        assertFalse("A storage operation must not close the shared connection", storage.getConnection().isClosed());
        DB db = ((SQLiteConnection) storage.getConnection()).getDatabase();
        Field field = DB.class.getDeclaredField("stmts");
        field.setAccessible(true);
        assertEquals("Unclosed SQLite statement handles", 0, ((Set<?>) field.get(db)).size());
    }

    /**
     * 写入指定时间的更新消息，便于区分同一配置的不同历史记录。
     *
     * @param time 消息更新时间，单位为毫秒
     * @return 已写入的更新消息
     */
    private UpdateMessage seed(long time) {
        storage.getItemService().newItem("app", "key");
        UpdateMessage message = new UpdateMessage("app", "key", "value-" + time, new Date(time), 1);
        assertTrue(storage.getMessageService().newMessage(message));
        return message;
    }

    /**
     * 检查初始化数据库后建表语句已关闭。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void initializationReleasesTableStatement() throws Exception { assertReleased(); }

    /**
     * 检查 ACK 的增删改查和查询不到记录时都能释放资源。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void ackCrudAndMissingRowsReleaseResources() throws Exception {
        UpdateMessage message = seed(1000);
        UUID id = message.getUuid();
        assertTrue(storage.getAckService().initAck(id, Arrays.asList(1, 2, 3)));
        assertReleased();
        assertFalse(storage.getAckService().initAck(id, Arrays.asList(1, 2, 3)));
        assertReleased();
        assertTrue(storage.getAckService().recordAck(id, 2));
        assertEquals(Collections.singleton(2), storage.getAckService().getAck(id).getAckNodes());
        assertEquals(1, storage.getAckService().getAllAcks().size());
        assertReleased();
        assertTrue(storage.getAckService().removeAck(id));
        assertNull(storage.getAckService().getAck(id));
        assertFalse(storage.getAckService().removeAck(id));
        assertReleased();
    }

    /**
     * 反复查询数据库，检查未关闭的语句数量是否累积。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void repeatedQueriesDoNotAccumulateHandles() throws Exception {
        UpdateMessage message = seed(1000);
        assertTrue(storage.getAckService().initAck(message.getUuid(), Arrays.asList(1, 2, 3)));
        for (int i = 0; i < 100; i++) {
            assertNotNull(storage.getAckService().getAck(message.getUuid()));
            assertEquals(1, storage.getAckService().getAllAcks().size());
            assertNotNull(storage.getItemService().getItem("app", "key"));
            assertEquals(1, storage.getItemService().getAllItems().size());
            assertTrue(storage.getMessageService().exist(message.getUuid()));
            assertNotNull(storage.getMessageService().getMessageByUuid(message.getUuid()));
            assertEquals(1, storage.getMessageService().findMessages("app", "key").size());
        }
        assertReleased();
    }

    /**
     * 检查读取配置项和提前返回时，语句已释放且共享连接仍可使用。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void itemReadsAndEarlyReturnsKeepConnectionOpen() throws Exception {
        assertTrue(storage.getItemService().newItem("app", "key"));
        assertFalse(storage.getItemService().newItem("app", "key"));
        assertNotNull(storage.getItemService().getItem("app", "key"));
        assertNull(storage.getItemService().getItem("app", "missing"));
        assertEquals(1, storage.getItemService().getAllItems().size());
        assertFalse(storage.getMessageService().exist(new UUID(0, 1)));
        assertNull(storage.getMessageService().getMessageByUuid(new UUID(0, 1)));
        assertReleased();
    }

    /**
     * 检查不同类型的消息写入后均能读回，并且查询资源已释放。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void allMessageVariantsRemainReadableAndReleaseResources() throws Exception {
        UpdateMessage update = seed(1000);
        IncrementalUpdateMessage incremental = new IncrementalUpdateMessage("app", "key", update.getUuid(),
                Constants.ATOMIC_OPERATION_ADD_ENTRY, "entry", new Date(2000), 1);
        DeleteMessage delete = new DeleteMessage("app", "key", new Date(3000), 1);
        assertTrue(storage.getMessageService().newMessage(incremental));
        assertTrue(storage.getMessageService().newMessage(delete));
        assertFalse(storage.getMessageService().newMessage(update));
        assertEquals("value-1000", ((UpdateMessage) storage.getMessageService().getMessageByUuid(update.getUuid())).getValue());
        assertEquals(update.getUuid(), ((IncrementalUpdateMessage) storage.getMessageService().getMessageByUuid(incremental.getUuid())).getBaseMessageUuid());
        assertTrue(storage.getMessageService().getMessageByUuid(delete.getUuid()) instanceof DeleteMessage);
        assertEquals(3, storage.getMessageService().findMessages("app", "key").size());
        assertReleased();
    }

    /**
     * 检查回收操作保留最新消息，同时级联删除旧消息对应的 ACK。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void recyclingPreservesNewestMessagesAndCascadeDeletesAck() throws Exception {
        List<UpdateMessage> messages = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            UpdateMessage message = seed(i * 1000L);
            messages.add(message);
            assertTrue(storage.getAckService().initAck(message.getUuid(), Arrays.asList(1, 2, 3)));
        }
        storage.setRecycleStrategy(new SqliteMaxNumberRecycleStrategy(storage, 2));
        List<AbstractMessage> remaining = storage.getMessageService().findMessages("app", "key");
        Set<UUID> ids = new HashSet<>();
        for (AbstractMessage message : remaining) ids.add(message.getUuid());
        assertEquals(new HashSet<>(Arrays.asList(messages.get(2).getUuid(), messages.get(3).getUuid())), ids);
        assertNull(storage.getAckService().getAck(messages.get(0).getUuid()));
        assertEquals(2, storage.getAckService().getAllAcks().size());
        assertReleased();
    }

    /**
     * 检查参数绑定失败或违反数据库约束时语句仍会关闭。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void failedBindingAndConstraintViolationsReleaseStatements() throws Exception {
        assertNull(storage.getAckService().getAck(null));
        assertFalse(storage.getItemService().newItem("app", null));
        assertFalse(storage.getMessageService().newMessage(new UpdateMessage("missing", "item", "value", new Date(1000), 1)));
        assertFalse(storage.getAckService().initAck(new UUID(0, 1), Arrays.asList(1, 2, 3)));
        assertReleased();
    }

    /**
     * 检查解析 ACK 数据失败后，结果集和语句都已关闭。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void ackParsingExceptionReleasesResultAndStatement() throws Exception {
        UpdateMessage message = seed(1000);
        try (PreparedStatement statement = storage.getConnection().prepareStatement(
                "INSERT INTO ack(message_uuid,node_list,ack_nodes) VALUES (?,'invalid-json','[]')")) {
            statement.setString(1, message.getUuid().toString());
            statement.executeUpdate();
        }
        assertNull(storage.getAckService().getAck(message.getUuid()));
        assertNull(storage.getAckService().getAllAcks());
        assertReleased();
    }

    /**
     * 检查解析消息时即使抛出运行时异常，查询资源也能释放。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void uncheckedMessageParsingExceptionAlsoReleasesResources() throws Exception {
        UpdateMessage message = seed(1000);
        try (PreparedStatement statement = storage.getConnection().prepareStatement(
                "UPDATE message SET message_type='incremental_update',base_message_uuid='invalid-uuid' WHERE uuid=?")) {
            statement.setString(1, message.getUuid().toString());
            statement.executeUpdate();
        }
        try {
            storage.getMessageService().getMessageByUuid(message.getUuid());
            fail("Malformed UUID should retain the existing exception behavior");
        } catch (IllegalArgumentException expected) {
            assertReleased();
        }
    }

    /**
     * 检查多个线程共用连接读取数据时，各自的查询语句均能正常释放。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
    @Test public void concurrentReadersUseIndependentStatementsOnSharedConnection() throws Exception {
        final UpdateMessage message = seed(1000);
        storage.getAckService().initAck(message.getUuid(), Arrays.asList(1, 2, 3));
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int worker = 0; worker < 4; worker++) futures.add(pool.submit(() -> {
                for (int i = 0; i < 100; i++) {
                    assertNotNull(storage.getAckService().getAck(message.getUuid()));
                    assertEquals(1, storage.getAckService().getAllAcks().size());
                }
            }));
            for (Future<?> future : futures) future.get(20, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertReleased();
    }
}
