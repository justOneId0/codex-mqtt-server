package com.example.mqttserver.model;

/**
 * 功能描述：表示 Broker 内部统一流转的订阅注册事件。
 * 使用场景：协议层解析出 SUBSCRIBE 报文后，转换成该模型交给订阅注册表维护。
 * 模块归属：Broker 模型模块。
 */
public record BrokerSubscribeEnvelope(String clientId, MqttSubscribePacket subscribePacket) {
}
