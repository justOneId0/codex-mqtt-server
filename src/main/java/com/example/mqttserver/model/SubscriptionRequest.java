package com.example.mqttserver.model;

/**
 * 功能描述：描述单条 SUBSCRIBE 指令中的 Topic Filter 与请求 QoS。
 * 使用场景：客户端发送一个或多个订阅条件时，由 Broker 用该模型统一承载。
 * 模块归属：协议模型模块。
 */
public record SubscriptionRequest(String topicFilter, int requestedQos) {
}
