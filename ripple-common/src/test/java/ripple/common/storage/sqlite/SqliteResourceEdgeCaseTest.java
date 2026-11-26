package ripple.common.storage.sqlite;

import org.junit.Test;
import org.sqlite.SQLiteConnection;
import org.sqlite.core.DB;
import ripple.common.entity.UpdateMessage;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.Date;
import java.util.Set;
import java.util.UUID;

import static org.junit.Assert.*;

public class SqliteResourceEdgeCaseTest {
    private static void assertReleased(SqliteStorage storage) throws Exception {
        Connection connection = storage.getConnection();
        assertFalse(connection.isClosed());
        Field field = DB.class.getDeclaredField("stmts");
        field.setAccessible(true);
        assertEquals(0, ((Set<?>) field.get(((SQLiteConnection) connection).getDatabase())).size());
    }

    private static void initTables(SqliteStorage storage) throws Exception {
        Method method = SqliteStorage.class.getDeclaredMethod("initTables");
        method.setAccessible(true); method.invoke(storage);
    }

    private static int ackTableCount(Connection connection) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='ack'")) {
            assertTrue(rows.next()); return rows.getInt(1);
        }
    }

    @Test public void realReadOnlyInitializationFailureReleasesStatementAndCanRecover() throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        try {
            try (Statement statement = storage.getConnection().createStatement()) {
                statement.executeUpdate("DROP TABLE ack");
                statement.execute("PRAGMA query_only=ON");
            }
            initTables(storage); // Existing catch behavior reports the real SQLITE_READONLY error.
            assertEquals(0, ackTableCount(storage.getConnection()));
            assertReleased(storage);
            try (Statement statement = storage.getConnection().createStatement()) {
                statement.execute("PRAGMA query_only=OFF");
            }
            initTables(storage);
            assertEquals(1, ackTableCount(storage.getConnection()));
            assertReleased(storage);
        } finally { storage.close(); }
    }

    @Test public void malformedUuidDuringRecyclingReleasesOpenQuery() throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        try {
            assertTrue(storage.getItemService().newItem("app", "key"));
            try (Statement statement = storage.getConnection().createStatement()) {
                statement.executeUpdate("INSERT INTO message(uuid,item_application_name,item_key,message_type,new_value,last_update,last_update_id) VALUES ('invalid-uuid','app','key','update','value',1000,1)");
            }
            try {
                storage.getRecycleStrategy().recycle("app", "key");
                fail("Malformed UUID must preserve existing exception behavior");
            } catch (IllegalArgumentException expected) {
                assertReleased(storage);
            }
        } finally { storage.close(); }
    }

    @Test public void closingStatementsDoesNotCommitCallerTransaction() throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        try {
            Connection connection = storage.getConnection();
            connection.setAutoCommit(false);
            assertTrue(storage.getItemService().newItem("app", "key"));
            UpdateMessage message = new UpdateMessage("app", "key", "value", new Date(1000), 1);
            assertTrue(storage.getMessageService().newMessage(message));
            assertNotNull(storage.getMessageService().getMessageByUuid(message.getUuid()));
            assertFalse(connection.getAutoCommit());
            assertReleased(storage);
            connection.rollback();
            connection.setAutoCommit(true);
            assertNull(storage.getMessageService().getMessageByUuid(message.getUuid()));
            assertNull(storage.getItemService().getItem("app", "key"));
            assertReleased(storage);
        } finally { storage.close(); }
    }

    @Test public void fileDatabaseCanBeReopenedWithPersistentDataAndReleasedHandles() throws Exception {
        Path directory = Files.createTempDirectory("ripple-jdbc-audit-");
        Path file = directory.resolve("storage.db");
        UUID id = new UUID(10, 20);
        SqliteStorage storage = null;
        try {
            storage = new SqliteStorage(file.toString(), 3);
            assertTrue(storage.getItemService().newItem("app", "key"));
            assertTrue(storage.getMessageService().newMessage(new UpdateMessage(id,"app","key","persisted",new Date(1000),1)));
            assertReleased(storage);
            storage.close();
            for (int i = 0; i < 10; i++) {
                storage = new SqliteStorage(file.toString(), 3);
                assertEquals("persisted", ((UpdateMessage) storage.getMessageService().getMessageByUuid(id)).getValue());
                assertEquals(1, storage.getItemService().getAllItems().size());
                assertReleased(storage);
                storage.close();
            }
        } finally {
            if (storage != null) storage.close();
            Files.deleteIfExists(file);
            Files.deleteIfExists(directory.resolve("storage.db-journal"));
            Files.deleteIfExists(directory.resolve("storage.db-wal"));
            Files.deleteIfExists(directory.resolve("storage.db-shm"));
            Files.deleteIfExists(directory);
        }
    }
}
