// 消息转发实验二的 JVM 入口。以相同负载运行原线程池、共享线程池或共享线程池加分批调度。

import io.netty.channel.nio.NioEventLoopGroup;
import ripple.client.RippleClient;
import ripple.client.core.tcp.handler.DispatchRequestHandler;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.ClientMetadata;
import ripple.common.entity.UpdateMessage;
import ripple.common.tcp.message.DispatchRequest;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class CompareProbe {
    private static final int MESSAGES = 100;
    private static final int WORKERS = 8;
    private static final int TARGET_LIMIT = 256;
    private static final int CHUNK_SIZE = 16;

    /**
     * 建立本机连接、预热后发送 100 条更新，并输出正式窗口内的 JVM 指标。
     *
     * @param args 第一个参数是方案名，其余参数是 TCP 接收端端口
     * @throws Exception 建立连接、载入原转发方法或运行实验失败
     */
    public static void main(String[] args) throws Exception {
        // 复测基线时使用与原方案相同的每次新建线程池策略。
        System.setProperty("ripple.forwarding.legacy", "true");
        var client = new RippleClient(Collections.emptyList(), ":memory:", "127.0.0.1");
        var network = new NioEventLoopGroup(4);
        client.setWorkerGroup(network);
        try {
            List<ClientMetadata> targets = connect(client, args);
            client.getClientListCache().put("bench", targets);
            var request = new DispatchRequest();
            request.setClientListSignature("bench");
            var handler = new DispatchRequestHandler(client);
            Method dispatch = handler.getClass().getDeclaredMethod(
                    "dispatchMessage", io.netty.channel.Channel.class, DispatchRequest.class, AbstractMessage.class);
            dispatch.setAccessible(true);
            try (SharedForwarder forwarder = createForwarder(args[0])) {
                measure(client, targets, request, handler, dispatch, forwarder);
            }
        } finally {
            // 关闭网络线程和数据库在计时结束之后进行。
            network.shutdownGracefully(0, 3, TimeUnit.SECONDS).sync();
            client.getStorage().close();
        }
    }

    /**
     * 为本轮每个接收端预建一个本机 TCP 连接。
     *
     * @param client 被测 Ripple 客户端
     * @param args 方案名和接收端端口
     * @return 可用于转发的目标列表
     * @throws IOException 有连接建立失败
     */
    private static List<ClientMetadata> connect(RippleClient client, String[] args) throws IOException {
        List<ClientMetadata> targets = new ArrayList<>();
        for (int index = 1; index < args.length; index++) {
            var target = new ClientMetadata("127.0.0.1", Integer.parseInt(args[index]));
            targets.add(target);
            if (!client.findOrConnectToClient(target).isActive()) {
                throw new IOException("Cannot connect to port " + args[index]);
            }
        }
        return targets;
    }

    /**
     * 根据方案创建转发执行器。
     *
     * @param scheme 实验方案名
     * @return 共享执行器，原方案返回 null
     */
    private static SharedForwarder createForwarder(String scheme) {
        return switch (scheme) {
            case "original" -> null;
            case "shared" -> new SharedForwarder(WORKERS, TARGET_LIMIT, 1);
            case "batched" -> new SharedForwarder(WORKERS, TARGET_LIMIT, CHUNK_SIZE);
            default -> throw new IllegalArgumentException("Unknown scheme: " + scheme);
        };
    }

    /**
     * 用同样的预热、负载和计时协议测量三个方案。
     *
     * @param client 被测客户端
     * @param targets 预建连接的目标列表
     * @param request 原转发方法读取的目标列表标识
     * @param handler 原转发请求处理器
     * @param dispatch 通过反射读取的原转发方法
     * @param forwarder 共享执行器，原方案传入 null
     * @throws Exception 发送失败或与控制脚本的阶段同步失败
     */
    private static void measure(RippleClient client, List<ClientMetadata> targets, DispatchRequest request,
                                DispatchRequestHandler handler, Method dispatch, SharedForwarder forwarder)
            throws Exception {
        var input = new BufferedReader(new InputStreamReader(System.in));
        for (int index = -5; index < 0; index++) {
            send(index, client, targets, request, handler, dispatch, forwarder);
        }
        System.out.println("WARM");
        awaitSignal(input, "warm-ok");
        System.gc();
        Thread.sleep(180);

        var threads = ManagementFactory.getThreadMXBean();
        var memory = ManagementFactory.getMemoryMXBean();
        var cpu = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long heapBefore = memory.getHeapMemoryUsage().getUsed();
        long heapMax = heapBefore;
        long priorTasks = forwarder == null ? 0 : forwarder.submittedTasks();
        System.out.println("READY");
        awaitSignal(input, "go");
        threads.resetPeakThreadCount();
        int threadsBefore = threads.getThreadCount();
        long started = threads.getTotalStartedThreadCount();
        long cpuStart = cpu.getProcessCpuTime();
        long start = System.nanoTime();
        for (int index = 1; index <= MESSAGES; index++) {
            send(index, client, targets, request, handler, dispatch, forwarder);
            heapMax = Math.max(heapMax, memory.getHeapMemoryUsage().getUsed());
        }
        System.out.println("SENT");
        awaitSignal(input, "received-all");
        long elapsed = System.nanoTime() - start;
        long cpuUsed = cpu.getProcessCpuTime() - cpuStart;
        long tasks = forwarder == null ? (long) MESSAGES * targets.size() : forwarder.submittedTasks() - priorTasks;
        int workers = forwarder == null ? 0 : forwarder.createdWorkers();
        System.out.printf("END %d %d %d %d %d %d %d %d %d%n", threadsBefore, threads.getPeakThreadCount(),
                threads.getTotalStartedThreadCount() - started, heapBefore, heapMax, elapsed, cpuUsed, tasks, workers);
    }

    /**
     * 检查控制脚本的阶段确认，连接关闭或确认顺序错误时结束实验。
     *
     * @param input 与控制脚本共享的标准输入
     * @param expected 本阶段应收到的确认文本
     * @throws IOException 读取失败或确认文本错误
     */
    private static void awaitSignal(BufferedReader input, String expected) throws IOException {
        if (!expected.equals(input.readLine())) {
            throw new IOException("Missing signal: " + expected);
        }
    }

    /**
     * 构造与实验一相同的 1 KiB 更新消息并提交给本轮转发方案。
     *
     * @param index 消息编号，同时用于接收端核验 UUID
     * @param client 被测客户端
     * @param targets 本轮转发目标
     * @param request 原方案的转发请求
     * @param handler 原方案调用的处理器
     * @param dispatch 原方案调用的方法
     * @param forwarder 共享执行器，原方案传入 null
     * @throws Exception 反射调用失败或共享执行器等待名额时被中断
     */
    private static void send(int index, RippleClient client, List<ClientMetadata> targets,
                             DispatchRequest request, DispatchRequestHandler handler, Method dispatch,
                             SharedForwarder forwarder) throws Exception {
        var message = new UpdateMessage(new UUID(0, index), "demo", "key", "x".repeat(1024), new Date(), 1);
        if (forwarder == null) {
            dispatch.invoke(handler, null, request, message);
        } else {
            forwarder.forward(client, targets, message);
        }
    }
}
