package com.example.mqttserver.broker;

import com.example.mqttserver.model.BrokerPublishEnvelope;
import java.io.IOException;
import java.util.Map;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

/**
 * 功能描述：根据 Topic 订阅关系把发布消息路由到一个或多个在线客户端。
 * 使用场景：协议层收到 PUBLISH 报文或 Broker 触发遗嘱消息后，都会进入该服务做转发。
 * 模块归属：Broker 核心模块。
 */
@Service
public class BrokerRoutingService {

    private static final Logger log = LoggerFactory.getLogger(BrokerRoutingService.class);

    private final SubscriptionRegistry subscriptionRegistry;
    private final BrokerSessionRegistry brokerSessionRegistry;

    /**
     * 功能说明：装配 Broker 路由所需的订阅表与在线会话表。
     * 参数说明：subscriptionRegistry 负责 Topic 匹配，brokerSessionRegistry 负责定位在线连接。
     * 返回值说明：构造器无返回值，由 Spring 创建路由服务实例。
     * 关键逻辑说明：路由服务不保存连接状态，只依赖注册表查询在线目标。
     */
    public BrokerRoutingService(SubscriptionRegistry subscriptionRegistry,
                                BrokerSessionRegistry brokerSessionRegistry) {
        this.subscriptionRegistry = subscriptionRegistry;
        this.brokerSessionRegistry = brokerSessionRegistry;
    }

    /**
     * 功能说明：处理内部发布事件并把消息转发给所有匹配订阅者。
     * 参数说明：message 的 payload 为统一的 Broker 发布消息封装。
     * 返回值说明：无返回值，消息转发结果通过日志和连接状态体现。
     * 关键逻辑说明：对每个订阅者使用 min(发布 QoS, 授权 QoS) 计算最终投递 QoS。
     */
    @ServiceActivator(inputChannel = "brokerPublishChannel")
    public void routePublish(Message<BrokerPublishEnvelope> message) {
        BrokerPublishEnvelope envelope = message.getPayload();
        Map<String, Integer> subscribers = subscriptionRegistry.findMatchingSubscribers(envelope.topic());
        if (subscribers.isEmpty()) {
            log.debug("No subscribers for topic={}", envelope.topic());
            return;
        }

        for (Map.Entry<String, Integer> subscriber : subscribers.entrySet()) {
            brokerSessionRegistry.getConnection(subscriber.getKey()).ifPresent(connection -> {
                MqttMessage outbound = new MqttMessage(envelope.mqttMessage().getPayload());
                outbound.setQos(Math.min(envelope.mqttMessage().getQos(), subscriber.getValue()));
                outbound.setRetained(envelope.mqttMessage().isRetained());
                try {
                    connection.sendPublish(envelope.topic(), outbound);
                } catch (IOException ex) {
                    log.warn("Failed to route publish to subscriber. clientId={}, topic={}, error={}",
                        subscriber.getKey(), envelope.topic(), ex.getMessage());
                    connection.closeUnexpected("route publish failed");
                }
            });
        }
    }
}
