// 验证共享转发线程池在任务排满时快速返回，以及超出容量的请求不会部分提交。

package ripple.client.core;

import org.junit.Test;
import ripple.client.RippleClient;
import ripple.common.entity.ClientMetadata;
import ripple.common.entity.UpdateMessage;
import io.netty.channel.Channel;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class ClientForwarderTest {
    /**
     * 阻塞唯一工作线程，验证两个目标只占一个排队位置，队满时拒绝下一条消息。
     *
     * @throws Exception 等待转发任务时被中断
     */
    @Test(timeout = 5000)
    public void rejectsWholeMessageWhenCapacityIsExhausted() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        RippleClient client = new RippleClient(Collections.emptyList(), ":memory:", "127.0.0.1") {
            /**
             * 暂停工作线程，直到测试释放它，随后模拟目标离线。
             *
             * @param target 转发目标
             * @return null，表示测试目标离线
             */
            @Override
            public Channel findOrConnectToClient(ClientMetadata target) {
                attempts.incrementAndGet();
                entered.countDown();
                try {
                    if (!release.await(3, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Test did not release sender");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }
        };
        ClientForwarder forwarder = new ClientForwarder(client, 1, 1, false);
        try {
            ClientMetadata first = new ClientMetadata("127.0.0.1", 1);
            ClientMetadata second = new ClientMetadata("127.0.0.1", 2);
            client.getClientListCache().put("one", Collections.singletonList(first));
            client.getClientListCache().put("two", Arrays.asList(first, second));
            UpdateMessage message = new UpdateMessage("app", "key", "value", new Date(), 1);
            assertTrue(forwarder.forward(null, "one", message));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTrue(forwarder.forward(null, "two", message));
            assertFalse(forwarder.forward(null, "two", message));
            release.countDown();
            forwarder.close();
            assertEquals(3, attempts.get());
            assertFalse(forwarder.forward(null, "one", message));
        } finally {
            release.countDown();
            forwarder.close();
            client.getStorage().close();
        }
    }
}
