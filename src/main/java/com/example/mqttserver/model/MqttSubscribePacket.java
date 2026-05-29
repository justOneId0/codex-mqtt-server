package com.example.mqttserver.model;

import java.util.List;

/**
 * 功能描述：表示 Broker 解析出的 SUBSCRIBE 报文。
 * 使用场景：客户端订阅 Topic 时，协议处理层将 packetId 和订阅项列表交给订阅注册服务。
 * 模块归属：协议模型模块。
 */
public record MqttSubscribePacket(int packetId, List<SubscriptionRequest> subscriptions) {
}
