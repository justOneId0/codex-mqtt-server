package com.example.mqttserver.model;

/**
 * 功能描述：表示 Broker 解析出的 PUBLISH 报文。
 * 使用场景：客户端发布消息后，协议处理层将 Topic、QoS 和载荷交给路由服务使用。
 * 模块归属：协议模型模块。
 */
public record MqttPublishPacket(String topic,
                                byte[] payload,
                                int qos,
                                boolean retain,
                                Integer packetId,
                                boolean dup) {
}
