package com.example.mqttserver.model;

/**
 * 功能描述：表示 Broker 解析出的 CONNECT 报文核心字段。
 * 使用场景：连接建立后，协议处理层将 CONNECT 解析成该模型交给连接管理服务校验。
 * 模块归属：协议模型模块。
 */
public record MqttConnectPacket(String clientId,
                                String username,
                                String password,
                                int keepAliveSeconds,
                                LastWillMessage lastWillMessage) {
}
