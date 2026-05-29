package com.example.mqttserver.handler;

import com.example.mqttserver.model.BrokerPublishEnvelope;
import com.example.mqttserver.model.MqttPublishPacket;
import com.example.mqttserver.transport.ClientConnection;
import java.io.IOException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.springframework.integration.mqtt.support.MqttHeaders;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * 功能描述：处理 MQTT PUBLISH 报文，并把消息转交给 Broker 内部路由通道。
 * 使用场景：客户端向 Broker 发布业务消息后，该处理器负责完成内部转发和 QoS1 应答。
 * 模块归属：协议处理模块。
 */
@Component
public class PublishPacketHandler {

    private final MessageChannel brokerPublishChannel;

    /**
     * 功能说明：装配 PUBLISH 处理所需的内部发布通道。
     * 参数说明：brokerPublishChannel 为 Broker 内部统一的发布事件通道。
     * 返回值说明：构造器无返回值，由 Spring 创建处理器实例。
     * 关键逻辑说明：协议层只负责把消息转入内部消息模型，不直接做订阅匹配。
     */
    public PublishPacketHandler(MessageChannel brokerPublishChannel) {
        this.brokerPublishChannel = brokerPublishChannel;
    }

    /**
     * 功能说明：将 PUBLISH 报文转换成内部消息并按 QoS 规则返回 PUBACK。
     * 参数说明：connection 为当前客户端连接；packet 为解析后的发布报文。
     * 返回值说明：无返回值，转发和确认会通过内部路由与 transport 完成。
     * 关键逻辑说明：当前 Broker 支持 QoS 0/1，收到 QoS1 上行后会立即返回 PUBACK。
     */
    public void handle(ClientConnection connection, MqttPublishPacket packet) throws IOException {
        if (packet.qos() > 1) {
            throw new IOException("Broker only supports QoS 0 and QoS 1");
        }

        MqttMessage mqttMessage = new MqttMessage(packet.payload());
        mqttMessage.setQos(packet.qos());
        mqttMessage.setRetained(packet.retain());
        brokerPublishChannel.send(MessageBuilder
            .withPayload(new BrokerPublishEnvelope(connection.getClientId(), packet.topic(), mqttMessage))
            .setHeader(MqttHeaders.TOPIC, packet.topic())
            .setHeader(MqttHeaders.QOS, packet.qos())
            .build());

        if (packet.qos() == 1 && packet.packetId() != null) {
            connection.sendPubAck(packet.packetId());
        }
    }
}
