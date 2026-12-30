// JDBC 查询探针。反复读取固定的三条 ACK 记录并统计驱动仍在跟踪的语句。

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.sqlite.SQLiteConnection;
import org.sqlite.core.DB;
import org.sqlite.core.SafeStmtPtr;
import ripple.common.entity.Ack;
import ripple.common.storage.sqlite.SqliteStorage;

/**
 * Causal mechanism fixture: original getAck/getAllAcks, with only statement
 * lifetime varied. No server, client, SQL rewrite, or application-source edit.
 */
public final class SqliteStatementProbe {
    private static volatile SqliteStorage retainedStorage;
    private static byte[] emergencyReserve = new byte[262144];

    private static final class Capture implements InvocationHandler {
        private final Connection original;
        // Reused but cleared after EACH call, including in baseline.
        // It never becomes an accumulating second owner of old statements.
        private final List<PreparedStatement> current = new ArrayList<>(2);
        private long prepared;
        private long explicitlyClosed;

        /**
         * 记录需要被代理的真实连接。
         *
         * @param original 用于执行 JDBC 调用的真实连接
         */
        Capture(Connection original) {
            this.original = original;
        }

        /**
         * 将调用转发给真实连接并跟踪新建的预编译语句。
         *
         * @param proxy 代理对象
         * @param method 被调用的方法
         * @param arguments 方法参数
         * @return 真实 JDBC 调用结果
         * @throws Throwable 真实 JDBC 方法或代理出错
         */
        @Override
        public Object invoke(Object proxy, Method method, Object[] arguments) throws Throwable {
            try {
                Object result = method.invoke(original, arguments);
                if (method.getName().equals("prepareStatement") && result instanceof PreparedStatement) {
                    current.add((PreparedStatement) result);
                    prepared++;
                }
                return result;
            } catch (InvocationTargetException exception) {
                throw exception.getCause();
            }
        }

        /**
         * 清空本次查询跟踪的语句引用，按实验模式决定是否额外关闭语句。
         *
         * @param treatment 为真时由探针关闭本次查询创建的语句
         * @throws Exception 关闭语句失败
         */
        void finish(boolean treatment) throws Exception {
            try {
                if (treatment) {
                    for (PreparedStatement statement : current) {
                        statement.close();
                        explicitlyClosed++;
                    }
                }
            } finally {
                current.clear();
            }
        }
    }

    /**
     * 触发 GC 并读取当前 Java 堆使用量。
     *
     * @return 堆使用字节数
     * @throws InterruptedException 等待回收时被中断
     */
    private static long usedAfterGc() throws InterruptedException {
        for (int i = 0; i < 3; i++) {
            System.gc();
            Thread.sleep(100);
        }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    /**
     * 查看 SQLite 驱动中仍未释放的语句。
     *
     * @param original 真实 SQLite JDBC 连接
     * @return 驱动中仍有效的语句数量
     * @throws Exception 访问驱动内部字段失败
     */
    private static long livePointers(Connection original) throws Exception {
        DB database = ((SQLiteConnection) original).getDatabase();
        Field field = DB.class.getDeclaredField("stmts");
        field.setAccessible(true);
        Set<?> pointers = (Set<?>) field.get(database);
        long live = 0;
        for (Object pointer : pointers) {
            if (!(pointer instanceof SafeStmtPtr)) {
                throw new AssertionError("Driver statement-set type changed");
            }
            if (!((SafeStmtPtr) pointer).isClosed()) live++;
        }
        if (live != pointers.size()) {
            throw new AssertionError("Closed SafeStmtPtr still in DB.stmts");
        }
        return live;
    }

    /**
     * 插入固定的三条 ACK 及其关联数据。
     *
     * @param raw 真实 JDBC 连接
     * @param uuids 数据关联使用的消息 UUID
     * @throws Exception 准备测试数据失败
     */
    private static void seed(Connection raw, UUID[] uuids) throws Exception {
        try (PreparedStatement statement = raw.prepareStatement(
                "INSERT INTO item(application_name,[key]) VALUES ('statement_probe','fixed_key');")) {
            statement.executeUpdate();
        }
        try (PreparedStatement message = raw.prepareStatement(
                "INSERT INTO message(uuid,item_application_name,item_key,message_type,new_value,last_update,last_update_id) VALUES (?,'statement_probe','fixed_key','Update','fixed',?,1);");
             PreparedStatement ack = raw.prepareStatement(
                "INSERT INTO ack(message_uuid,node_list,ack_nodes) VALUES (?,'[1,2,3]','[1,2,3]');")) {
            for (int i = 0; i < uuids.length; i++) {
                message.setString(1, uuids[i].toString());
                message.setLong(2, 1000L + i);
                message.executeUpdate();
                ack.setString(1, uuids[i].toString());
                ack.executeUpdate();
            }
        }
    }

    /**
     * 交替调用列表查询和单条查询并校验结果。
     *
     * @param storage 被测的 SQLite 存储
     * @param uuids 测试记录的消息标识
     * @param operation 本次查询序号
     */
    private static void query(SqliteStorage storage, UUID[] uuids, int operation) {
        if ((operation & 1) == 0) {
            List<Ack> all = storage.getAckService().getAllAcks();
            if (all == null || all.size() != uuids.length) {
                throw new IllegalStateException("Original getAllAcks failed or changed row count");
            }
            for (Ack ack : all) {
                if (ack.getNodeList().size() != 3 || ack.getAckNodes().size() != 3) {
                    throw new AssertionError("Unexpected ACK content");
                }
            }
        } else {
            UUID expected = uuids[operation % uuids.length];
            Ack ack = storage.getAckService().getAck(expected);
            if (ack == null || !expected.equals(ack.getMessageUuid())
                    || ack.getNodeList().size() != 3 || ack.getAckNodes().size() != 3) {
                throw new IllegalStateException("Original getAck failed or changed ACK content");
            }
        }
    }

    /**
     * 输出语句计数和内存检查点，并等候外部采样。
     *
     * @param mode 是否由探针额外关闭语句
     * @param operations 已完成查询数
     * @param status 检查点状态
     * @param capture JDBC 调用跟踪器
     * @param raw 原始连接
     * @param start 计时起点，单位为纳秒
     * @param checkpointPauseMs 等待采样的毫秒数
     * @throws Exception 采样或检查点输出失败
     */
    private static void checkpoint(String mode, int operations, String status,
                                   Capture capture, Connection raw, long start,
                                   long checkpointPauseMs) throws Exception {
        long heap = usedAfterGc();
        long live = livePointers(raw);
        System.out.printf("original_ack_queries,%s,%d,%s,%d,%d,%d,%d,%d,%d%n",
                mode, operations, status, capture.prepared, capture.explicitlyClosed,
                live, heap, Runtime.getRuntime().maxMemory(),
                (System.nanoTime() - start) / 1000000);
        System.out.flush();
        System.err.printf("checkpoint mode=%s operations=%d live_driver_statements=%d epoch_ms=%d%n",
                mode, operations, live, System.currentTimeMillis());
        if (checkpointPauseMs > 0) Thread.sleep(checkpointPauseMs);
    }

    /**
     * 填充基准数据后执行重复 ACK 查询实验。
     *
     * @param arguments 依次为运行模式、查询次数和检查点等待毫秒数
     * @throws Exception 初始化或查询探针执行失败
     */
    public static void main(String[] arguments) throws Exception {
        String mode = arguments.length == 0 ? "baseline" : arguments[0];
        if (!mode.equals("baseline") && !mode.equals("close")) {
            throw new IllegalArgumentException("mode must be baseline or close");
        }
        int maximum = arguments.length < 2 ? 50000 : Integer.parseInt(arguments[1]);
        long pauseMs = arguments.length < 3 ? 3000 : Long.parseLong(arguments[2]);
        if (maximum < 1 || pauseMs < 0) throw new IllegalArgumentException("Invalid count or pause");
        System.err.println("pid=" + ManagementFactory.getRuntimeMXBean().getName()
                + " mode=" + mode + " fixed_ack_rows=3 max_operations=" + maximum);
        System.err.println("scope=original ACK query method calls; treatment only closes each newly created PreparedStatement after return.");
        // In-memory SQLite isolates statement memory from disk I/O and user DBs.
        SqliteStorage storage = new SqliteStorage(":memory:", 3);
        retainedStorage = storage;
        Connection raw = storage.getConnection();
        UUID[] uuids = {new UUID(0x41434b50524f4245L, 1), new UUID(0x41434b50524f4245L, 2),
                new UUID(0x41434b50524f4245L, 3)};
        seed(raw, uuids);
        Capture capture = new Capture(raw);
        Connection proxy = (Connection) Proxy.newProxyInstance(
                SqliteStatementProbe.class.getClassLoader(), new Class<?>[]{Connection.class}, capture);
        Field connectionField = SqliteStorage.class.getDeclaredField("connection");
        connectionField.setAccessible(true);
        connectionField.set(storage, proxy);
        System.out.println("scope,mode,operations,status,prepared_statements,explicitly_closed,driver_live_statements,after_gc_heap_bytes,max_heap_bytes,elapsed_ms");
        long start = System.nanoTime();
        int completed = 0;
        try {
            checkpoint(mode, 0, "OK", capture, raw, start, pauseMs);
            for (int operation = 1; operation <= maximum; operation++) {
                try {
                    query(storage, uuids, operation);
                } finally {
                    capture.finish(mode.equals("close"));
                }
                completed = operation;
                if (operation == 1000 || operation == 10000 || operation == 50000
                        || operation == maximum) {
                    checkpoint(mode, operation, "OK", capture, raw, start, pauseMs);
                }
            }
            // Sampling is completed before this close, which finalizes all DB resources.
        } catch (OutOfMemoryError failure) {
            emergencyReserve = null;
            System.err.println("OOM after completed_operations=" + completed);
            checkpoint(mode, completed, "OOM", capture, raw, start, pauseMs);
            System.exit(2);
        } catch (Exception failure) {
            System.err.println("FAIL after completed_operations=" + completed + " type="
                    + failure.getClass().getName() + " detail=" + failure.getMessage());
            checkpoint(mode, completed, "FAIL", capture, raw, start, pauseMs);
            throw failure;
        } finally {
            raw.close();
        }
    }
}
