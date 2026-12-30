// 消息转发基线实验。记录每个转发工作线程的启动、退出和存活时间。

import ripple.client.RippleClient;
import ripple.client.core.tcp.handler.DispatchRequestHandler;
import ripple.common.entity.*;
import ripple.common.tcp.message.DispatchRequest;
import io.netty.channel.nio.NioEventLoopGroup;
import java.util.*;
import java.lang.management.*;
import java.io.*;
import jdk.jfr.*;
import jdk.jfr.consumer.*;
import java.nio.file.*;

public class Probe {
 /**
  * 运行一次 JFR 转发实验。
  *
  * @param args 所有本机 TCP 接收端的监听端口
  * @throws Exception 初始化、转发或读写录制文件失败
  */
 public static void main(String[] args) throws Exception {
        // 复测基线时使用与原方案相同的每次新建线程池策略。
        System.setProperty("ripple.forwarding.legacy", "true");
  RippleClient c=new RippleClient(Collections.emptyList(),":memory:","127.0.0.1");
  c.setWorkerGroup(new NioEventLoopGroup(4));
  List<ClientMetadata> targets=new ArrayList<>();
  for(String port:args){
   ClientMetadata peer=new ClientMetadata("127.0.0.1",Integer.parseInt(port));
   targets.add(peer);
   if(!c.findOrConnectToClient(peer).isActive()) throw new IOException();
  }
  // 预建连接并预填缓存，单独测量命中缓存的转发路径。
  c.getClientListCache().put("bench",targets);
  DispatchRequest req=new DispatchRequest();
  req.setClientListSignature("bench");
  var handler=new DispatchRequestHandler(c);
  var dispatch=handler.getClass().getDeclaredMethod("dispatchMessage",io.netty.channel.Channel.class, DispatchRequest.class, AbstractMessage.class);
  dispatch.setAccessible(true);
  var threads=ManagementFactory.getThreadMXBean();
  var memory=ManagementFactory.getMemoryMXBean();
  var cpu=(com.sun.management.OperatingSystemMXBean)ManagementFactory.getOperatingSystemMXBean();
  var input=new BufferedReader(new InputStreamReader(System.in));
  try(Recording rec=new Recording()){
   rec.enable("jdk.ThreadStart").withoutStackTrace();
   rec.enable("jdk.ThreadEnd").withoutStackTrace();
   rec.start();
   for(int i=-5;i<=1;i++){
    if(i==0) continue;
    if(i==1){
     System.out.println("WARM");
     input.readLine();
     System.gc();
     Thread.sleep(180);
     break;
    }
    dispatch.invoke(handler,null,req,new UpdateMessage(new UUID(0,i),"demo","key","x".repeat(1024),new Date(),1));
   }
   long heap0=memory.getHeapMemoryUsage().getUsed(), heap=heap0;
   System.out.println("READY");
   input.readLine();
   // Python 接收端已确认预热消息到齐，从这里记录正式负载。
   threads.resetPeakThreadCount();
   int base=threads.getThreadCount();
   long started=threads.getTotalStartedThreadCount(), cpu0=cpu.getProcessCpuTime(), t=System.nanoTime();
   for(int i=1;i<=100;i++){
    dispatch.invoke(handler,null,req,new UpdateMessage(new UUID(0,i),"demo","key","x".repeat(1024),new Date(),1));
    heap=Math.max(heap,memory.getHeapMemoryUsage().getUsed());
   }
   System.out.println("SENT");
   input.readLine();
   // Python 收齐所有正式消息后才回复，计时包含等待消息到达。
   long elapsed=System.nanoTime()-t, cpuTime=cpu.getProcessCpuTime()-cpu0;
   long count=threads.getTotalStartedThreadCount()-started;
   System.out.println("END "+base+" "+threads.getPeakThreadCount()+" "+count+" "+heap0+" "+heap+" "+elapsed+" "+cpuTime);
   Thread.sleep(120);
   rec.stop();
   Path file=Path.of(System.getProperty("recording"));
   rec.dump(file);
   Map<String,java.time.Instant> births=new HashMap<>();
   long ns=0;
   int ended=0;
   try(RecordingFile events=new RecordingFile(file)){
    while(events.hasMoreEvents()){
     var ev=events.readEvent();
     var th=ev.getThread("thread");
     if(th==null) continue;
     String name=th.getJavaName();
     if(name==null || !name.startsWith("pool-"))continue;
     if(ev.getEventType().getName().equals("jdk.ThreadStart"))births.put(name,ev.getStartTime());
    }
   }
   // 每条预热消息对应一组线程，跳过最早的五组。
   int first = births.keySet().stream()
       .mapToInt(name -> Integer.parseInt(name.split("-")[1]))
       .min().orElseThrow() + 5;
   try(RecordingFile events=new RecordingFile(file)){
    while(events.hasMoreEvents()){
     var ev=events.readEvent();
     var th=ev.getThread("thread");
     if(th==null || !ev.getEventType().getName().equals("jdk.ThreadEnd"))continue;
     String name=th.getJavaName();
     if(births.containsKey(name) && Integer.parseInt(name.split("-")[1])>=first){
      ns+=java.time.Duration.between(births.get(name),ev.getStartTime()).toNanos();
      ended++;
     }
    }
   }
   System.out.println("JFR "+births.keySet().stream().filter(n->Integer.parseInt(n.split("-")[1])>=first).count()+" "+ended+" "+ns);
  }
  System.exit(0);
 }
}

