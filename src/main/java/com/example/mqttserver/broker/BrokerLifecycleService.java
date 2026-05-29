package com.example.mqttserver.broker;

import com.example.mqttserver.config.BrokerProperties;
import com.example.mqttserver.model.BrokerClientSession;
import com.example.mqttserver.model.BrokerPublishEnvelope;
import com.example.mqttserver.model.LastWillMessage;
import com.example.mqttserver.model.MqttConnectPacket;
import com.example.mqttserver.transport.ClientConnection;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.integration.mqtt.support.MqttHeaders;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

/**
 * 功能描述：负责 Broker 连接准入、断链清理和遗嘱消息发布等连接生命周期管理。
 * 使用场景：CONNECT 通过协议层解析后进入该服务做鉴权与注册，断连时也由该服务统一收尾。
 * 模块归属：Broker 核心模块。
 */
@Service
public class BrokerLifecycleService {

    private static final Logger log = LoggerFactory.getLogger(BrokerLifecycleService.class);

    private final BrokerProperties brokerProperties;
    private final BrokerSessionRegistry brokerSessionRegistry;
    private final SubscriptionRegistry subscriptionRegistry;
    private final MessageChannel brokerPublishChannel;

    /**
     * 功能说明：装配连接生命周期管理所需的配置、会话表、订阅表和内部发布通道。
     * 参数说明：各参数分别负责配置读取、在线连接登记、订阅清理和遗嘱消息投递。
     * 返回值说明：构造器无返回值，由 Spring 创建生命周期服务实例。
     * 关键逻辑说明：连接管理和消息路由分开实现，避免 Broker 代码职责混杂。
     */
    public BrokerLifecycleService(BrokerProperties brokerProperties,
                                  BrokerSessionRegistry brokerSessionRegistry,
                                  SubscriptionRegistry subscriptionRegistry,
                                  MessageChannel brokerPublishChannel) {
        this.brokerProperties = brokerProperties;
        this.brokerSessionRegistry = brokerSessionRegistry;
        this.subscriptionRegistry = subscriptionRegistry;
        this.brokerPublishChannel = brokerPublishChannel;
    }

    /**
     * 功能说明：校验 CONNECT 报文并把通过校验的连接注册为在线会话。
     * 参数说明：connection 为当前 TCP 连接；packet 为解析后的 CONNECT 报文。
     * 返回值说明：返回 MQTT CONNACK 中的 return code，0 表示通过，其它值表示拒绝原因。
     * 关键逻辑说明：这里统一完成非匿名校验、用户名密码校验和 clientId 唯一性校验。
     */
    public byte acceptConnection(ClientConnection connection, MqttConnectPacket packet) {
        if (!StringUtils.hasText(packet.clientId())) {
            return 0x02;
        }
        if (!brokerProperties.allowAnonymous()) {
            if (!StringUtils.hasText(packet.username()) || !StringUtils.hasText(packet.password())) {
                return 0x04;
            }
        }
        if (StringUtils.hasText(brokerProperties.username())
            && StringUtils.hasText(brokerProperties.password())
            && (!brokerProperties.username().equals(packet.username())
            || !brokerProperties.password().equals(packet.password()))) {
            return 0x04;
        }

        BrokerClientSession session = new BrokerClientSession(
            packet.clientId(),
            packet.username(),
            packet.keepAliveSeconds(),
            packet.lastWillMessage(),
            connection.getRemoteAddress());
        if (!brokerSessionRegistry.register(packet.clientId(), connection)) {
            return 0x02;
        }

        connection.bindSession(session);
        log.info("MQTT client connected. clientId={}, username={}, remoteAddress={}",
            session.getClientId(), session.getUsername(), session.getRemoteAddress());
        return 0x00;
    }

    /**
     * 功能说明：处理客户端断链后的注册表清理与遗嘱消息发布。
     * 参数说明：connection 为断开的 TCP 连接；graceful 表示是否主动 DISCONNECT；reason 为断链原因。
     * 返回值说明：无返回值，方法会完成会话清理并按需发布遗嘱消息。
     * 关键逻辑说明：只有非优雅断链且配置了遗嘱消息时，Broker 才会触发遗嘱广播。
     */
    public void handleDisconnected(ClientConnection connection, boolean graceful, String reason) {
        BrokerClientSession session = connection.getSession();
        if (session == null) {
            return;
        }

        brokerSessionRegistry.unregister(session.getClientId(), connection);
        subscriptionRegistry.removeClient(session.getClientId());
        log.info("MQTT client disconnected. clientId={}, graceful={}, reason={}",
            session.getClientId(), graceful, reason);

        if (!graceful && session.getLastWillMessage() != null) {
            publishLastWill(session.getClientId(), session.getLastWillMessage());
        }
    }

    /**
     * 功能说明：把断链客户端的遗嘱消息投递到 Broker 内部发布通道。
     * 参数说明：clientId 为已断链客户端标识；lastWillMessage 为 CONNECT 阶段声明的遗嘱内容。
     * 返回值说明：无返回值，内部路由器会继续把遗嘱消息转发给匹配订阅者。
     * 关键逻辑说明：Broker 只负责原样发布遗嘱，不对业务 Topic 做任何语义解释。
     */
    public void publishLastWill(String clientId, LastWillMessage lastWillMessage) {
        MqttMessage mqttMessage = new MqttMessage(lastWillMessage.payload());
        mqttMessage.setQos(lastWillMessage.qos());
        mqttMessage.setRetained(lastWillMessage.retain());
        brokerPublishChannel.send(MessageBuilder
            .withPayload(new BrokerPublishEnvelope(clientId, lastWillMessage.topic(), mqttMessage))
            .setHeader(MqttHeaders.TOPIC, lastWillMessage.topic())
            .setHeader(MqttHeaders.QOS, lastWillMessage.qos())
            .build());
        log.info("Published last will message. clientId={}, topic={}", clientId, lastWillMessage.topic());
    }
}
