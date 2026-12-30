// 正式客户端转发回归：验证连接失败、异步写入、列表等待、线程复用及客户端重启。
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.ImmediateEventExecutor;
import ripple.client.RippleClient;
import ripple.client.core.ClientForwarder;
import ripple.common.entity.*;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;

public class ForwardingChecks {
    static final ClientMetadata TARGET=new ClientMetadata("127.0.0.1",5001);
    static final UpdateMessage MSG=new UpdateMessage("demo","key","value",new Date(),1);
    static final Set<Thread> workers=ConcurrentHashMap.newKeySet();

    /** 断言失败即终止，避免将未执行完的检查记为通过。
     * @param ok 期望条件
     * @param name 检查项目
     */
    static void check(boolean ok,String name){
        if(!ok) throw new AssertionError(name);
        System.out.println("PASS "+name);
    }
    /** 模拟可手动完成的网络写入，异步回调仍由正式代码安装。 */
    static final class Link extends NioSocketChannel {
        final BlockingQueue<ChannelPromise> writes=new LinkedBlockingQueue<>();
        /** 提供测试连接状态。@return 始终可写 */
        @Override public boolean isActive(){return true;}
        /** 提供日志所需本地地址。@return 回环地址 */
        @Override public InetSocketAddress localAddress(){return new InetSocketAddress("127.0.0.1",3001);}
        /** 提供日志所需远端地址。@return 回环地址 */
        @Override public InetSocketAddress remoteAddress(){return new InetSocketAddress("127.0.0.1",5001);}
        /** 截获一次写入。
         * @param msg 待发送的协议对象
         * @return 由测试线程完成的结果
         */
        @Override public ChannelFuture writeAndFlush(Object msg){
            var promise=new DefaultChannelPromise(this,ImmediateEventExecutor.INSTANCE);
            writes.add(promise);
            return promise;
        }
        /** 等待写入，超时视为失败。
         * @return 本次写入的结果句柄
         * @throws Exception 超时或被中断
         */
        ChannelPromise next() throws Exception{
            var p=writes.poll(2,TimeUnit.SECONDS);
            if(p==null) throw new TimeoutException();
            return p;
        }
    }
    /** 等待队列腾出位置，在截止时间内只允许一次成功提交。
     * @param f 受测转发器
     * @throws Exception 线程中断或超时
     */
    static void submit(ClientForwarder f) throws Exception{
        long end=System.nanoTime()+2_000_000_000L;
        while(!f.forward(null,"one",MSG)){
            if(System.nanoTime()>end)throw new TimeoutException("permit");
            Thread.sleep(5);
        }
    }
    /** 依次执行故障注入和客户端生命周期测试。
     * @param args 无需参数
     * @throws Exception 测试运行失败
     */
    public static void main(String[] args) throws Exception{
        var loop=new NioEventLoopGroup(1);
        var link=new Link();
        loop.register(link).sync();
        var client=new RippleClient(Collections.emptyList(),":memory:","127.0.0.1"){
            boolean offline=true;
            /** 第一次连接返回失败，此后使用可控连接。
             * @param target 目标客户端
             * @return 首次返回空值，后续返回模拟通道
             */
            @Override public Channel findOrConnectToClient(ClientMetadata target){
                workers.add(Thread.currentThread());
                if(offline){offline=false;return null;}
                return link;
            }
        };
        client.getClientListCache().put("one",List.of(TARGET));
        var f=new ClientForwarder(client,1,1,false);
        try{
            submit(f);
            submit(f);
            var first=link.next();
            submit(f);
            check(link.writes.poll(150,TimeUnit.MILLISECONDS)==null,
                  "pending write holds permit while next message waits");
            first.setFailure(new java.io.IOException("injected"));
            link.next().setSuccess();
            check(workers.size()==1,"async failure restored permit and worker reused");
            for(int i=0;i<256;i++)if(!f.forward(link,"missing",MSG))throw new AssertionError();
            link.next().setSuccess();
            check(link.writes.isEmpty()&&!f.forward(link,"extra",MSG),"coalesced request and waiting limit");
            Thread.sleep(5300);
            check(client.getPendingMessages().isEmpty(),"target list timeout");
            check(f.forward(link,"retry",MSG),"new request after timeout");
            link.next().setSuccess();
            f.onTargetList("retry",List.of(TARGET));
            link.next().setSuccess();
            f.close();
            for(Thread t:workers)t.join(1000);
            check(workers.stream().noneMatch(Thread::isAlive)&&!f.forward(null,"one",MSG),"resolved and closed");
            check(client.start(),"start");
            var before=client.getForwarder();
            submit(before);
            link.next().setSuccess();
            check(client.stop()&&before.isClosed(),"stop");
            client.setApiPort(0);
            client.setUiPort(0);
            check(client.start()&&client.getForwarder()!=before,"restart");
            submit(client.getForwarder());
            link.next().setSuccess();
            check(client.stop(),"write after restart and stop");
        } finally {
            if(client.isRunning())client.stop();
            f.close();
            client.getForwarder().close();
            client.getStorage().close();
            link.close().sync();
            loop.shutdownGracefully(0,1,TimeUnit.SECONDS).sync();
        }
    }
}
