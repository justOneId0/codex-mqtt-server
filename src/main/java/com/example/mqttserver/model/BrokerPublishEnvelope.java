package com.example.mqttserver.model;

import org.eclipse.paho.client.mqttv3.MqttMessage;

/**
 * 功能描述：表示 Broker 内部统一流转的发布消息封装。
 * 使用场景：协议层解析出的 PUBLISH 报文和遗嘱消息都会转换成该模型进入路由服务。
 * 模块归属：Broker 模型模块。
 */
public record BrokerPublishEnvelope(String publisherClientId, String topic, MqttMessage mqttMessage) {
}
