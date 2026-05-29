package com.example.mqttserver.handler;

import com.example.mqttserver.model.BrokerSubscribeEnvelope;
import com.example.mqttserver.model.MqttSubscribePacket;
import com.example.mqttserver.transport.ClientConnection;
import java.io.IOException;
import java.util.List;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * 功能描述：处理 MQTT SUBSCRIBE 报文，负责写入订阅表并回写 SUBACK。
 * 使用场景：客户端订阅 Topic Filter 时，该处理器把订阅事件转交给 Broker 核心模块。
 * 模块归属：协议处理模块。
 */
@Component
public class SubscribePacketHandler {

    private final MessageChannel brokerSubscribeChannel;

    /**
     * 功能说明：装配 SUBSCRIBE 处理所需的内部订阅通道。
     * 参数说明：brokerSubscribeChannel 为 Broker 内部统一的订阅注册通道。
     * 返回值说明：构造器无返回值，由 Spring 创建处理器实例。
     * 关键逻辑说明：协议层回写 SUBACK 之前，先让订阅表完成更新，避免消息到达时漏路由。
     */
    public SubscribePacketHandler(MessageChannel brokerSubscribeChannel) {
        this.brokerSubscribeChannel = brokerSubscribeChannel;
    }

    /**
     * 功能说明：把 SUBSCRIBE 报文写入内部订阅通道并回写授权 QoS。
     * 参数说明：connection 为当前连接；packet 为解析后的订阅报文。
     * 返回值说明：无返回值，订阅注册结果体现在内存订阅表和 SUBACK 上。
     * 关键逻辑说明：当前 Broker 最高仅授权 QoS1，因此会对客户端请求的 QoS 做上限截断。
     */
    public void handle(ClientConnection connection, MqttSubscribePacket packet) throws IOException {
        brokerSubscribeChannel.send(MessageBuilder
            .withPayload(new BrokerSubscribeEnvelope(connection.getClientId(), packet))
            .build());

        List<Integer> grantedQos = packet.subscriptions().stream()
            .map(subscription -> Math.min(subscription.requestedQos(), 1))
            .toList();
        connection.sendSubAck(packet.packetId(), grantedQos);
    }
}
