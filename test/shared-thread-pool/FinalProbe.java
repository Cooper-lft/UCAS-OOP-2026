// 通过反射调用两个版本各自的正式分派方法，记录提交结果、线程及内存指标。
import ripple.client.RippleClient;
import ripple.client.core.tcp.handler.DispatchRequestHandler;
import ripple.common.entity.*;
import ripple.common.tcp.message.DispatchRequest;
import io.netty.channel.nio.NioEventLoopGroup;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.io.*;
import java.lang.management.ManagementFactory;
import javax.management.ObjectName;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import java.nio.file.Path;

public class FinalProbe {
    /** 读取与 jcmd VM.native_memory summary 相同的 JVM 诊断命令。
     * @param i 当前消息编号，0 为负载前
     * @throws Exception 诊断命令失败
     */
    static void nmt(int i) throws Exception {
        String result = (String) ManagementFactory.getPlatformMBeanServer().invoke(
            new ObjectName("com.sun.management:type=DiagnosticCommand"), "vmNativeMemory",
            new Object[]{new String[]{"summary","scale=KB"}},new String[]{"[Ljava.lang.String;"});
        System.err.println("NMT sample "+i+"\n"+result);
    }
    /** 等待接收端确认本次操作。
     * @param input 控制管道
     * @throws IOException 控制器断开
     */
    static void waitFor(BufferedReader input) throws IOException {
        if(input.readLine()==null) throw new EOFException();
    }
    /** 执行预热和正式转发，采集 JVM 数据。
     * @param args 版本、负载模式、分析模式及接收端端口
     * @throws Exception 连接、采样或转发失败
     */
    public static void main(String[] args) throws Exception {
        boolean old=args[0].equals("old"), paced=args[1].equals("paced");
        boolean profile=args[2].equals("profile");
        var input=new BufferedReader(new InputStreamReader(System.in));
        var client=new RippleClient(Collections.emptyList(),":memory:","127.0.0.1");
        var net=new NioEventLoopGroup(4);
        client.setWorkerGroup(net);
        try {
            var targets=new ArrayList<ClientMetadata>();
            for(int i=3;i<args.length;i++){
                var t=new ClientMetadata("127.0.0.1",Integer.parseInt(args[i]));
                if(!client.findOrConnectToClient(t).isActive()) throw new IOException();
                targets.add(t);
            }
            client.getClientListCache().put("bench",targets);
            var request=new DispatchRequest();
            request.setClientListSignature("bench");
            var handler=new DispatchRequestHandler(client);
            var method=Arrays.stream(handler.getClass().getDeclaredMethods())
                .filter(m->m.getName().equals("dispatchMessage")).findFirst().orElseThrow();
            method.setAccessible(true);
            var threads=ManagementFactory.getThreadMXBean();
            var mem=ManagementFactory.getMemoryMXBean();
            var cpu=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
            long origin=0,start=0,initial=0,heap=0;
            Recording rec=null;
            // 预热逐条确认，正式窗口不包含预热与连接建立。
            for(int i=-5;i<=100;i++){
                if(i==0){
                    System.gc();
                    Thread.sleep(200);
                    if(profile){
                        rec=new Recording();
                        for(String event:List.of("ThreadStart","ThreadEnd","ThreadCPULoad","JavaThreadStatistics","GarbageCollection","ObjectAllocationSample"))
                            rec.enable("jdk."+event);
                        rec.start();
                        nmt(0);
                    }
                    System.out.println("READY");
                    waitFor(input);
                    threads.resetPeakThreadCount();
                    initial=threads.getTotalStartedThreadCount();
                    start=cpu.getProcessCpuTime();
                    origin=System.nanoTime();
                    continue;
                }
                // 固定速率对照。落后时记录偏差，不跳过消息。
                if(i>0 && args[1].equals("fixed")){
                    long due=origin+(i-1)*50_000_000L;
                    long left;
                    while((left=due-System.nanoTime())>0)java.util.concurrent.locks.LockSupport.parkNanos(left);
                    System.err.println("LAG_NS "+(System.nanoTime()-due));
                }
                var msg=new UpdateMessage(new UUID(0,i),"demo","key","x".repeat(1024),new Date(),1);
                Object result=method.invoke(handler,old?new Object[]{request,msg}:new Object[]{null,request,msg});
                System.out.println("SEND "+i+" "+(Boolean.FALSE.equals(result)?0:1));
                heap=Math.max(heap,mem.getHeapMemoryUsage().getUsed());
                if(profile && i>0 && i%10==0)nmt(i);
                if(i<0 || paced)waitFor(input);
            }
            System.out.println("DONE");
            waitFor(input);
            long used=cpu.getProcessCpuTime()-start;
            System.out.println("END "+threads.getPeakThreadCount()+" "+(threads.getTotalStartedThreadCount()-initial)
                +" "+heap+" "+used);
            if(profile){
                Thread.sleep(300);
                rec.stop();
                var path=Path.of("threads.jfr");
                rec.dump(path);
                rec.close();
                int creates=0,ends=0;
                try(var events=new RecordingFile(path)){
                    while(events.hasMoreEvents()){
                        var e=events.readEvent();
                        String type=e.getEventType().getName();
                        if(!type.equals("jdk.ThreadStart")&&!type.equals("jdk.ThreadEnd"))continue;
                        String name=e.getThread("thread").getJavaName();
                        if(name.startsWith("pool-")||name.equals("ripple-forward")){
                            if(type.endsWith("Start"))creates++; else ends++;
                        }
                    }
                }
                System.out.println("JFR "+creates+" "+ends);
            }
        } finally {
            if(!old)client.getForwarder().close();
            net.shutdownGracefully(0,3,TimeUnit.SECONDS).sync();
            client.getStorage().close();
        }
    }
}
