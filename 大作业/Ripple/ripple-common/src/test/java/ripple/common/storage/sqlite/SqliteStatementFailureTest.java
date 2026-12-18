// JDBC 故障测试。通过代理模拟执行或关闭时的异常，检查真实 SQLite 语句是否被释放。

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

    /**
     * 为每个语句创建位置列出适用的故障。只有查询操作才测试关闭结果集时的异常。
     *
     * @return 每组参数依次为类名、方法名、语句序号、是否查询和故障类型
     */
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

    /**
     * 指定本次测试在哪条语句上模拟异常。
     *
     * @param owner 创建语句的类名
     * @param method 创建语句的方法名
     * @param occurrence 方法内第几次创建语句，从 1 开始
     * @param query 该语句是否执行查询
     * @param fault 要模拟的异常发生时机
     */
    public SqliteStatementFailureTest(String owner, String method, int occurrence, boolean query, Fault fault) {
        this.owner = owner; this.method = method; this.occurrence = occurrence;
        this.query = query; this.fault = fault;
    }

    /**
     * 通过反射调用真实 JDBC 对象的方法，并将原始异常传给调用方。
     *
     * @param delegate 实际执行方法的对象
     * @param called 被代理的方法
     * @param arguments 调用参数
     * @return 真实方法的返回值，方法无返回值时为 null
     * @throws Throwable 反射调用失败或真实方法抛出的异常
     */
    private static Object invokeReal(Object delegate, Method called, Object[] arguments) throws Throwable {
        try { return called.invoke(delegate, arguments); }
        catch (InvocationTargetException exception) { throw exception.getCause(); }
    }

    /**
     * 记录测试确实触发了故障，并构造包含出错位置的异常。
     *
     * @return 供代理抛出的数据库异常
     */
    private SQLException failure() {
        injected = true;
        return new SQLException("Injected " + fault + " at " + owner + "." + method + "#" + occurrence);
    }

    /**
     * 为语句创建代理，在执行前后或实际关闭资源后模拟异常。
     *
     * @param real 驱动创建的真实语句
     * @param api 代理需要实现的 JDBC 语句接口
     * @return 可以按指定时机抛出异常的语句代理
     */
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

    /**
     * 拦截语句创建调用，只为指定方法中指定序号的语句添加故障。
     *
     * @param raw 原始数据库连接
     * @return 用于替换测试存储连接的代理
     */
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

    /**
     * 读取 SQLite 驱动内部登记的语句数量。
     *
     * @param raw 未经代理包装的 SQLite 连接
     * @return 当前仍由驱动登记的语句数
     * @throws Exception 测试准备或执行过程中发生异常
     */
    private static int live(Connection raw) throws Exception {
        Field field = DB.class.getDeclaredField("stmts");
        field.setAccessible(true);
        return ((Set<?>) field.get(((SQLiteConnection) raw).getDatabase())).size();
    }

    /**
     * 插入一个配置项及四条带 ACK 的历史消息，供查询和回收测试使用。
     *
     * @param raw 用于准备数据的原始连接
     * @throws Exception 测试准备或执行过程中发生异常
     */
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

    /**
     * 按参数选择要测试的存储操作，使其执行到指定的语句。
     *
     * @param storage 已装入连接代理的存储实例
     * @throws Exception 测试准备或执行过程中发生异常
     */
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

    /**
     * 确认故障实际发生，检查未关闭语句数恢复到操作前的水平，并再次查询以验证连接可用。
     *
     * @throws Exception 测试准备或执行过程中发生异常
     */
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
