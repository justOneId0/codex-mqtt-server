package com.example.mqttserver.model;

/**
 * 功能描述：描述 MQTT CONNECT 包中携带的遗嘱消息定义。
 * 使用场景：客户端异常断连时，Broker 根据该定义向订阅者广播离线消息。
 * 模块归属：协议模型模块。
 */
public record LastWillMessage(String topic, byte[] payload, int qos, boolean retain) {
}
