package com.example.mqttserver.broker;

import com.example.mqttserver.model.BrokerSubscribeEnvelope;
import com.example.mqttserver.model.SubscriptionRequest;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

/**
 * 功能描述：维护 Broker 内存中的 Topic 订阅表，并负责基于 Topic 匹配订阅者。
 * 使用场景：SUBSCRIBE 报文进入后更新订阅表，PUBLISH 路由时根据该表查找目标客户端。
 * 模块归属：Broker 核心模块。
 */
@Service
public class SubscriptionRegistry {

    private final ConcurrentMap<String, ConcurrentMap<String, Integer>> subscriptionsByClient =
        new ConcurrentHashMap<>();

    /**
     * 功能说明：接收内部订阅事件并写入内存订阅表。
     * 参数说明：message 的 payload 包含 clientId 与订阅列表。
     * 返回值说明：无返回值，订阅关系会直接缓存在内存结构中。
     * 关键逻辑说明：同一客户端重复订阅同一 Topic Filter 时，以最新 QoS 覆盖旧值。
     */
    @ServiceActivator(inputChannel = "brokerSubscribeChannel")
    public void registerSubscriptions(Message<BrokerSubscribeEnvelope> message) {
        BrokerSubscribeEnvelope envelope = message.getPayload();
        ConcurrentMap<String, Integer> clientSubscriptions =
            subscriptionsByClient.computeIfAbsent(envelope.clientId(), ignored -> new ConcurrentHashMap<>());
        for (SubscriptionRequest subscription : envelope.subscribePacket().subscriptions()) {
            clientSubscriptions.put(subscription.topicFilter(), Math.min(subscription.requestedQos(), 1));
        }
    }

    /**
     * 功能说明：根据具体 Topic 查找所有命中的订阅者及其授权 QoS。
     * 参数说明：topic 为待路由的实际主题名称。
     * 返回值说明：返回 clientId 到授权 QoS 的映射，供路由器逐个投递消息。
     * 关键逻辑说明：使用 MQTT `+` 和 `#` 规则做匹配，同时对同一客户端取最高授权 QoS。
     */
    public Map<String, Integer> findMatchingSubscribers(String topic) {
        Map<String, Integer> matches = new LinkedHashMap<>();
        for (Map.Entry<String, ConcurrentMap<String, Integer>> entry : subscriptionsByClient.entrySet()) {
            for (Map.Entry<String, Integer> subscription : entry.getValue().entrySet()) {
                if (matchesTopic(subscription.getKey(), topic)) {
                    matches.merge(entry.getKey(), subscription.getValue(), Math::max);
                }
            }
        }
        return matches;
    }

    /**
     * 功能说明：删除某个客户端持有的全部订阅关系。
     * 参数说明：clientId 为已断链客户端标识。
     * 返回值说明：无返回值，该客户端的订阅表将被整体移除。
     * 关键逻辑说明：客户端离线后必须清空订阅，避免消息继续路由到失效连接。
     */
    public void removeClient(String clientId) {
        subscriptionsByClient.remove(clientId);
    }

    /**
     * 功能说明：判断具体 Topic 是否命中指定 Topic Filter。
     * 参数说明：topicFilter 为订阅过滤器；topic 为实际消息主题。
     * 返回值说明：返回 true 表示命中，false 表示不命中。
     * 关键逻辑说明：实现 MQTT 3.1.1 中常用的 `+` 和 `#` 通配规则，满足 Broker 路由需求。
     */
    public boolean matchesTopic(String topicFilter, String topic) {
        String[] filterTokens = topicFilter.split("/", -1);
        String[] topicTokens = topic.split("/", -1);

        int filterIndex = 0;
        int topicIndex = 0;
        while (filterIndex < filterTokens.length && topicIndex < topicTokens.length) {
            String filterToken = filterTokens[filterIndex];
            if ("#".equals(filterToken)) {
                return filterIndex == filterTokens.length - 1;
            }
            if (!"+".equals(filterToken) && !filterToken.equals(topicTokens[topicIndex])) {
                return false;
            }
            filterIndex++;
            topicIndex++;
        }

        if (filterIndex == filterTokens.length && topicIndex == topicTokens.length) {
            return true;
        }
        return filterIndex == filterTokens.length - 1 && "#".equals(filterTokens[filterIndex]);
    }
}
