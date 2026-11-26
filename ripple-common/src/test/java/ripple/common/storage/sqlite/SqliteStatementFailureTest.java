package ripple.common.storage.sqlite;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.sqlite.SQLiteConnection;
import org.sqlite.core.DB;
import ripple.common.entity.*;

import java.lang.reflect.*;
import java.sql.*;
import java.util.*;
import java.util.Date;

import static org.junit.Assert.*;

/** Faults occur at the JDBC boundary; the resources and database remain real. */
@RunWith(Parameterized.class)
public class SqliteStatementFailureTest {
    enum Fault { BEFORE_EXECUTE, AFTER_EXECUTE, STATEMENT_CLOSE, RESULT_CLOSE }

    @Parameterized.Parameters(name = "{0}.{1}#{2}/{4}")
    public static Collection<Object[]> cases() {
        Object[][] sites = {
            {"SqliteAckService", "initAck", 1, false},
            {"SqliteAckService", "getAck", 1, true},
            {"SqliteAckService", "getAllAcks", 1, true},
            {"SqliteAckService", "recordAck", 1, false},
            {"SqliteAckService", "removeAck", 1, false},
            {"SqliteItemService", "getItem", 1, true},
            {"SqliteItemService", "getAllItems", 1, true},
            {"SqliteItemService", "newItem", 1, false},
            {"SqliteMessageService", "exist", 1, true},
            {"SqliteMessageService", "newUpdateMessage", 1, false},
            {"SqliteMessageService", "newDeleteMessage", 1, false},
            {"SqliteMessageService", "newIncrementalUpdateMessage", 1, false},
            {"SqliteMessageService", "getMessageByUuid", 1, true},
            {"SqliteMessageService", "findMessages", 1, true},
            {"SqliteMaxNumberRecycleStrategy", "recycle", 1, true},
            {"SqliteMaxNumberRecycleStrategy", "recycle", 2, true},
            {"SqliteMaxNumberRecycleStrategy", "recycle", 3, false},
            {"SqliteMaxNumberRecycleStrategy", "recycle", 4, true},
            {"SqliteStorage", "initTables", 1, false}
        };
        List<Object[]> result = new ArrayList<>();
        for (Object[] site : sites) {
            for (Fault fault : Fault.values()) {
                if (fault == Fault.RESULT_CLOSE && !((Boolean) site[3])) continue;
                result.add(new Object[]{site[0], site[1], site[2], site[3], fault});
            }
        }
        return result;
    }

    private final String owner;
    private final String method;
    private final int occurrence;
    private final boolean query;
    private final Fault fault;
    private int encountered;
    private boolean injected;
    private final UUID existing = new UUID(1, 4);
    private final UUID fresh = new UUID(2, 5);

    public SqliteStatementFailureTest(String owner, String method, int occurrence, boolean query, Fault fault) {
        this.owner = owner; this.method = method; this.occurrence = occurrence;
        this.query = query; this.fault = fault;
    }

    private static Object invokeReal(Object delegate, Method called, Object[] arguments) throws Throwable {
        try { return called.invoke(delegate, arguments); }
        catch (InvocationTargetException exception) { throw exception.getCause(); }
    }

    private SQLException failure() {
        injected = true;
        return new SQLException("Injected " + fault + " at " + owner + "." + method + "#" + occurrence);
    }

    private Object wrapStatement(final Statement real, Class<?> api) {
        return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{api}, (proxy, called, args) -> {
            boolean executes = called.getName().startsWith("execute");
            if (executes && fault == Fault.BEFORE_EXECUTE) throw failure();
            Object result = invokeReal(real, called, args);
            if (executes && fault == Fault.AFTER_EXECUTE) throw failure();
            if (called.getName().equals("close") && fault == Fault.STATEMENT_CLOSE) throw failure();
            if (result instanceof ResultSet && fault == Fault.RESULT_CLOSE) {
                final ResultSet rows = (ResultSet) result;
                return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSet.class},
                        (p, m, a) -> {
                            Object value = invokeReal(rows, m, a);
                            if (m.getName().equals("close")) throw failure();
                            return value;
                        });
            }
            return result;
        });
    }

    private Connection wrapConnection(final Connection raw) {
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, called, args) -> {
                    Object result = invokeReal(raw, called, args);
                    if (!called.getName().equals("prepareStatement") && !called.getName().equals("createStatement")) return result;
                    // Match the nearest production caller, not a parent method making nested queries.
                    StackTraceElement origin = null;
                    for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                        String name = frame.getClassName();
                        if (name.startsWith("ripple.common.storage.sqlite.") && !name.endsWith("Test")) {
                            origin = frame; break;
                        }
                    }
                    if (origin != null && origin.getClassName().endsWith("." + owner)
                            && origin.getMethodName().equals(method) && ++encountered == occurrence) {
                        return wrapStatement((Statement) result,
                                result instanceof PreparedStatement ? PreparedStatement.class : Statement.class);
                    }
                    return result;
                });
    }

    private static int live(Connection raw) throws Exception {
        Field field = DB.class.getDeclaredField("stmts");
        field.setAccessible(true);
        return ((Set<?>) field.get(((SQLiteConnection) raw).getDatabase())).size();
    }

    private void seed(Connection raw) throws Exception {
        try (Statement statement = raw.createStatement()) {
            statement.executeUpdate("INSERT INTO item(application_name,[key]) VALUES ('app','key')");
        }
        try (PreparedStatement message = raw.prepareStatement(
                "INSERT INTO message(uuid,item_application_name,item_key,message_type,new_value,last_update,last_update_id) VALUES (?,'app','key','update','value',?,1)");
             PreparedStatement ack = raw.prepareStatement(
                "INSERT INTO ack(message_uuid,node_list,ack_nodes) VALUES (?,'[1,2,3]','[1]')")) {
            for (int i = 1; i <= 4; i++) {
                UUID id = new UUID(1, i);
                message.setString(1, id.toString()); message.setLong(2, i * 1000); message.executeUpdate();
                ack.setString(1, id.toString()); ack.executeUpdate();
            }
        }
    }

    private void runOperation(SqliteStorage storage) throws Exception {
        switch (method) {
            case "initAck":
                // Remove only this ACK using a separate, correctly closed test statement.
                try (PreparedStatement statement = storage.getConnection().prepareStatement("DELETE FROM ack WHERE message_uuid=?")) {
                    statement.setString(1, existing.toString()); statement.executeUpdate();
                }
                storage.getAckService().initAck(existing, Arrays.asList(1, 2, 3)); break;
            case "getAck": storage.getAckService().getAck(existing); break;
            case "getAllAcks": storage.getAckService().getAllAcks(); break;
            case "recordAck": storage.getAckService().recordAck(existing, 2); break;
            case "removeAck": storage.getAckService().removeAck(existing); break;
            case "getItem": storage.getItemService().getItem("app", "key"); break;
            case "getAllItems": storage.getItemService().getAllItems(); break;
            case "newItem": storage.getItemService().newItem("app", "fresh"); break;
            case "exist": storage.getMessageService().exist(existing); break;
            case "newUpdateMessage": storage.getMessageService().newMessage(new UpdateMessage(fresh,"app","key","fresh",new Date(5000),1)); break;
            case "newDeleteMessage": storage.getMessageService().newMessage(new DeleteMessage(fresh,"app","key",new Date(5000),1)); break;
            case "newIncrementalUpdateMessage": storage.getMessageService().newMessage(new IncrementalUpdateMessage(fresh,"app","key",existing,Constants.ATOMIC_OPERATION_ADD_ENTRY,"entry",new Date(5000),1)); break;
            case "getMessageByUuid": storage.getMessageService().getMessageByUuid(existing); break;
            case "findMessages": storage.getMessageService().findMessages("app", "key"); break;
            case "recycle": storage.getRecycleStrategy().recycle("app", "key"); break;
            case "initTables":
                Method init = SqliteStorage.class.getDeclaredMethod("initTables");
                init.setAccessible(true); init.invoke(storage); break;
            default: throw new AssertionError(method);
        }
    }

    @Test public void jdbcFailureDoesNotRetainRealStatementResources() throws Exception {
        SqliteStorage storage = new SqliteStorage(":memory:", method.equals("recycle") ? 2 : 10);
        Connection raw = storage.getConnection();
        try {
            seed(raw);
            int before = live(raw);
            Field field = SqliteStorage.class.getDeclaredField("connection");
            field.setAccessible(true); field.set(storage, wrapConnection(raw));
            runOperation(storage);
            assertEquals("Statement resources retained after injected JDBC failure", before, live(raw));
            assertTrue("Fault site was not reached; test would otherwise be vacuous", injected);
            assertFalse("Shared connection must remain open", raw.isClosed());
            try (Statement statement = raw.createStatement(); ResultSet rows = statement.executeQuery("SELECT 42")) {
                assertTrue(rows.next()); assertEquals(42, rows.getInt(1));
            }
        } finally { raw.close(); }
    }
}
