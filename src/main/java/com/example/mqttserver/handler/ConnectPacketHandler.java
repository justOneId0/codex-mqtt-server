package com.example.mqttserver.handler;

import com.example.mqttserver.broker.BrokerLifecycleService;
import com.example.mqttserver.model.MqttConnectPacket;
import com.example.mqttserver.transport.ClientConnection;
import java.io.IOException;
import org.springframework.stereotype.Component;

/**
 * 功能描述：处理 MQTT CONNECT 报文，负责连接准入和 CONNACK 回写。
 * 使用场景：客户端连接建立后发送的第一帧必须是 CONNECT，该处理器负责完成接入握手。
 * 模块归属：协议处理模块。
 */
@Component
public class ConnectPacketHandler {

    private final BrokerLifecycleService brokerLifecycleService;

    /**
     * 功能说明：装配 CONNECT 处理所需的生命周期服务。
     * 参数说明：brokerLifecycleService 负责鉴权、会话注册和断链后的会话管理。
     * 返回值说明：构造器无返回值，由 Spring 创建处理器实例。
     * 关键逻辑说明：协议处理器只负责报文收敛，准入规则全部下沉到 Broker 核心服务。
     */
    public ConnectPacketHandler(BrokerLifecycleService brokerLifecycleService) {
        this.brokerLifecycleService = brokerLifecycleService;
    }

    /**
     * 功能说明：校验 CONNECT 报文并把结果通过 CONNACK 回写给客户端。
     * 参数说明：connection 为当前连接；packet 为解析后的 CONNECT 报文。
     * 返回值说明：无返回值，连接是否继续由回写结果和后续 transport 状态决定。
     * 关键逻辑说明：返回码非 0 时立即关闭连接，避免未通过鉴权的客户端继续发送报文。
     */
    public void handle(ClientConnection connection, MqttConnectPacket packet) throws IOException {
        byte returnCode = brokerLifecycleService.acceptConnection(connection, packet);
        connection.sendConnAck(false, returnCode);
        if (returnCode != 0x00) {
            connection.closeTransport();
        }
    }
}
