// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.client.core.tcp.handler;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ripple.client.RippleClient;
import ripple.common.entity.AbstractMessage;
import ripple.common.entity.Constants;
import ripple.common.entity.DeleteMessage;
import ripple.common.entity.IncrementalUpdateMessage;
import ripple.common.entity.Item;
import ripple.common.entity.UpdateMessage;
import ripple.common.tcp.Handler;
import ripple.common.tcp.Message;
import ripple.common.tcp.message.DispatchRequest;
import ripple.common.tcp.message.DispatchResponse;

import java.net.InetSocketAddress;
import java.text.SimpleDateFormat;
import java.util.Date;

public class DispatchRequestHandler implements Handler {
    private static final Logger LOGGER = LoggerFactory.getLogger(DispatchRequestHandler.class);
    private RippleClient rippleClient;

    public RippleClient getRippleClient() {
        return rippleClient;
    }

    public void setRippleClient(RippleClient rippleClient) {
        this.rippleClient = rippleClient;
    }

    public DispatchRequestHandler(RippleClient rippleClient) {
        this.setRippleClient(rippleClient);
    }

    private void applyMessage(AbstractMessage message) {
        String applicationName = message.getApplicationName();
        String key = message.getKey();
        Item item = this.getRippleClient().getStorage().getItemService().getItem(applicationName, key);
        if (item == null) {
            this.getRippleClient().getStorage().getItemService().newItem(applicationName, key);
        }
        if (!this.getRippleClient().getStorage().getMessageService().exist(message.getUuid())) {
            this.getRippleClient().getStorage().getMessageService().newMessage(message);
        }
    }

    @Override
    public Message handle(ChannelHandlerContext channelHandlerContext, Message message) {
        DispatchRequest dispatchRequest = (DispatchRequest) message;
        InetSocketAddress localAddress = ((NioSocketChannel) channelHandlerContext.channel()).localAddress();
        InetSocketAddress remoteAddress = ((NioSocketChannel) channelHandlerContext.channel()).remoteAddress();

        SimpleDateFormat simpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");


        boolean accepted = false;
        if (dispatchRequest.getOperationType().equals(Constants.MESSAGE_TYPE_UPDATE)) {
            LOGGER.info("[DispatchRequestHandler] [{}:{}<-->{}:{}] Receive DISPATCH request. UUID = {}, Client List Signature = {}, Message UUID = {}" +
                            ", Operation Type = {}, Application Name = {}, Key = {}, Value = {}, Last Update = {}" +
                            ", Last Update Server Id = {}."
                    , localAddress.getHostString(), localAddress.getPort(), remoteAddress.getHostString()
                    , remoteAddress.getPort(), dispatchRequest.getUuid(), dispatchRequest.getClientListSignature(), dispatchRequest.getMessageUuid()
                    , dispatchRequest.getOperationType(), dispatchRequest.getApplicationName(), dispatchRequest.getKey()
                    , dispatchRequest.getValue(), SimpleDateFormat.getDateTimeInstance().format(dispatchRequest.getLastUpdate())
                    , dispatchRequest.getLastUpdateServerId());
            AbstractMessage msg = new UpdateMessage(dispatchRequest.getMessageUuid(), dispatchRequest.getApplicationName()
                    , dispatchRequest.getKey(), dispatchRequest.getValue(), dispatchRequest.getLastUpdate(), dispatchRequest.getLastUpdateServerId());
            this.applyMessage(msg);
            accepted = this.dispatchMessage(channelHandlerContext.channel(), dispatchRequest, msg);
        } else if (dispatchRequest.getOperationType().equals(Constants.MESSAGE_TYPE_DELETE)) {
            LOGGER.info("[DispatchRequestHandler] [{}:{}<-->{}:{}] Receive DISPATCH request. UUID = {}, Client List Signature = {}, Message UUID = {}" +
                            ", Operation Type = {}, Application Name = {}, Key = {}, Last Update = {}" +
                            ", Last Update Server Id = {}."
                    , localAddress.getHostString(), localAddress.getPort(), remoteAddress.getHostString()
                    , remoteAddress.getPort(), dispatchRequest.getUuid(), dispatchRequest.getClientListSignature(), dispatchRequest.getMessageUuid()
                    , dispatchRequest.getOperationType(), dispatchRequest.getApplicationName(), dispatchRequest.getKey()
                    , SimpleDateFormat.getDateTimeInstance().format(dispatchRequest.getLastUpdate()), dispatchRequest.getLastUpdateServerId());
            AbstractMessage msg = new DeleteMessage(dispatchRequest.getMessageUuid(), dispatchRequest.getApplicationName()
                    , dispatchRequest.getKey(), dispatchRequest.getLastUpdate(), dispatchRequest.getLastUpdateServerId());
            this.applyMessage(msg);
            accepted = this.dispatchMessage(channelHandlerContext.channel(), dispatchRequest, msg);
        } else if (dispatchRequest.getOperationType().equals(Constants.MESSAGE_TYPE_INCREMENTAL_UPDATE)) {
            LOGGER.info("[DispatchRequestHandler] [{}:{}<-->{}:{}] Receive DISPATCH request. UUID = {}, Client List Signature = {}, Message UUID = {}" +
                            ", Operation Type = {}, Application Name = {}, Key = {}, Base Message UUID = {}" +
                            ", Atomic Operation = {}, Value = {}, Last Update = {}, Last Update Server Id = {}."
                    , localAddress.getHostString(), localAddress.getPort(), remoteAddress.getHostString()
                    , remoteAddress.getPort(), dispatchRequest.getUuid(), dispatchRequest.getClientListSignature(), dispatchRequest.getMessageUuid()
                    , dispatchRequest.getOperationType(), dispatchRequest.getApplicationName(), dispatchRequest.getKey()
                    , dispatchRequest.getBaseMessageUuid(), dispatchRequest.getAtomicOperation(), dispatchRequest.getValue()
                    , SimpleDateFormat.getDateTimeInstance().format(dispatchRequest.getLastUpdate()), dispatchRequest.getLastUpdateServerId());
            AbstractMessage msg = new IncrementalUpdateMessage(dispatchRequest.getMessageUuid(), dispatchRequest.getApplicationName()
                    , dispatchRequest.getKey(), dispatchRequest.getBaseMessageUuid(), dispatchRequest.getAtomicOperation()
                    , dispatchRequest.getValue(), dispatchRequest.getLastUpdate(), dispatchRequest.getLastUpdateServerId());
            this.applyMessage(msg);
            accepted = this.dispatchMessage(channelHandlerContext.channel(), dispatchRequest, msg);
        }

        // For logging
        try {
            boolean loadTestEnabled = false;
            if (loadTestEnabled) {
                long endTime = System.currentTimeMillis();
                String[] source = dispatchRequest.getValue().split(" ");
                long startTime = Long.parseLong(source[2]);
                System.out.println("[" + simpleDateFormat.format(new Date(System.currentTimeMillis()))
                        + "] Received: " + source[0] + "," + source[1] + "," + (endTime - startTime) + "ms. From DISPATCH.");
            }
        } catch (NumberFormatException ignored) {

        }

        DispatchResponse dispatchResponse = new DispatchResponse();
        dispatchResponse.setUuid(dispatchRequest.getUuid());
        dispatchResponse.setSuccess(accepted);
        LOGGER.info("[DispatchRequestHandler] [{}:{}<-->{}:{}] Send DISPATCH response. UUID = {}, Success = {}."
                , localAddress.getHostString(), localAddress.getPort(), remoteAddress.getHostString()
                , remoteAddress.getPort(), dispatchResponse.getUuid(), dispatchResponse.isSuccess());
        return dispatchResponse;
    }

    /**
     * 把目标列表查询和消息发送交给本客户端的转发器。
     *
     * @param origin 发出转发请求的服务器连接
     * @param request 包含目标列表标识的请求
     * @param message 本次配置更新
     * @return 消息已接收等待转发时返回 true
     */
    private boolean dispatchMessage(Channel origin, DispatchRequest request, AbstractMessage message) {
        return this.getRippleClient().getForwarder().forward(origin, request.getClientListSignature(), message);
    }
}
