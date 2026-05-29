package com.example.mqttserver.handler;

import com.example.mqttserver.transport.ClientConnection;
import java.io.IOException;
import org.springframework.stereotype.Component;

/**
 * 功能描述：处理 MQTT DISCONNECT 报文，负责标记优雅断链并关闭底层连接。
 * 使用场景：客户端主动发送 DISCONNECT 结束会话时，由该处理器统一收口。
 * 模块归属：协议处理模块。
 */
@Component
public class DisconnectPacketHandler {

    /**
     * 功能说明：标记当前连接为优雅断开并关闭底层 Socket。
     * 参数说明：connection 为当前 TCP 连接包装对象。
     * 返回值说明：无返回值，后续断链清理由 transport finally 块完成。
     * 关键逻辑说明：优雅断链不会触发遗嘱消息，因为客户端已经显式完成了 DISCONNECT。
     */
    public void handle(ClientConnection connection) throws IOException {
        connection.markGracefulDisconnect();
        connection.closeTransport();
    }
}
