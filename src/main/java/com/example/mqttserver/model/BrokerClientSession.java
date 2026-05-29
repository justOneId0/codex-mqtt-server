package com.example.mqttserver.model;

import java.net.SocketAddress;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 功能描述：表示 Broker 对单个 MQTT 客户端连接维护的会话状态。
 * 使用场景：连接认证通过后写入内存注册表，供路由、心跳检测和断链清理逻辑复用。
 * 模块归属：Broker 模型模块。
 */
public class BrokerClientSession {

    private final String clientId;
    private final String username;
    private final int keepAliveSeconds;
    private final LastWillMessage lastWillMessage;
    private final Instant connectedAt;
    private final SocketAddress remoteAddress;
    private final AtomicInteger nextPacketId;
    private volatile Instant lastSeenAt;

    /**
     * 功能说明：构造 Broker 客户端会话对象并初始化连接时间与出站报文序号。
     * 参数说明：各参数分别表示客户端身份、认证用户、保活配置、遗嘱消息和远端地址。
     * 返回值说明：构造器无返回值，用于创建内存中的连接会话对象。
     * 关键逻辑说明：出站 Packet Identifier 从 1 开始轮转，满足 QoS1 消息分发需要。
     */
    public BrokerClientSession(String clientId,
                               String username,
                               int keepAliveSeconds,
                               LastWillMessage lastWillMessage,
                               SocketAddress remoteAddress) {
        this.clientId = clientId;
        this.username = username;
        this.keepAliveSeconds = keepAliveSeconds;
        this.lastWillMessage = lastWillMessage;
        this.connectedAt = Instant.now();
        this.remoteAddress = remoteAddress;
        this.nextPacketId = new AtomicInteger(0);
        this.lastSeenAt = this.connectedAt;
    }

    /**
     * 功能说明：获取当前客户端唯一标识。
     * 参数说明：无参数，直接返回会话绑定的 clientId。
     * 返回值说明：返回 MQTT CONNECT 中声明的 clientId。
     * 关键逻辑说明：clientId 是 Broker 连接唯一性校验与路由分发的主键。
     */
    public String getClientId() {
        return clientId;
    }

    /**
     * 功能说明：获取建立连接时携带的用户名。
     * 参数说明：无参数，直接返回 CONNECT 包中的用户名。
     * 返回值说明：返回当前会话对应的用户名。
     * 关键逻辑说明：用户名用于非匿名连接校验和审计日志记录。
     */
    public String getUsername() {
        return username;
    }

    /**
     * 功能说明：获取会话声明的 MQTT keepalive 秒数。
     * 参数说明：无参数，直接返回当前会话的保活间隔。
     * 返回值说明：返回客户端期望的保活秒数。
     * 关键逻辑说明：Broker 会据此判断连接是否超时并在必要时触发遗嘱消息。
     */
    public int getKeepAliveSeconds() {
        return keepAliveSeconds;
    }

    /**
     * 功能说明：获取当前连接声明的遗嘱消息。
     * 参数说明：无参数，直接返回会话中的遗嘱定义。
     * 返回值说明：若客户端未声明遗嘱则返回 null。
     * 关键逻辑说明：异常断链时 Broker 只依据这里保存的内容执行遗嘱分发。
     */
    public LastWillMessage getLastWillMessage() {
        return lastWillMessage;
    }

    /**
     * 功能说明：获取连接建立时间。
     * 参数说明：无参数，直接返回会话创建时刻。
     * 返回值说明：返回当前会话首次通过 CONNECT 校验的时间。
     * 关键逻辑说明：连接审计和问题排查都依赖这个时间点。
     */
    public Instant getConnectedAt() {
        return connectedAt;
    }

    /**
     * 功能说明：获取当前连接的远端网络地址。
     * 参数说明：无参数，直接返回 Socket 远端地址。
     * 返回值说明：返回客户端发起连接的网络地址。
     * 关键逻辑说明：路由日志需要保留来源地址，便于识别异常客户端。
     */
    public SocketAddress getRemoteAddress() {
        return remoteAddress;
    }

    /**
     * 功能说明：获取最近一次收发 MQTT 报文的时间。
     * 参数说明：无参数，直接返回最新活动时间。
     * 返回值说明：返回当前会话最近一次活跃时刻。
     * 关键逻辑说明：保活超时检查依赖该时间判断连接是否已失活。
     */
    public Instant getLastSeenAt() {
        return lastSeenAt;
    }

    /**
     * 功能说明：在收到客户端报文或成功下发报文后刷新活动时间。
     * 参数说明：无参数，由连接线程在收发链路中调用。
     * 返回值说明：无返回值，直接更新会话内部状态。
     * 关键逻辑说明：保持 lastSeenAt 新鲜可以避免误判 keepalive 超时。
     */
    public void touch() {
        this.lastSeenAt = Instant.now();
    }

    /**
     * 功能说明：为 Broker 向客户端发送 QoS1 消息分配新的 Packet Identifier。
     * 参数说明：无参数，内部自动做 16 位循环递增。
     * 返回值说明：返回 1 到 65535 范围内的有效 packetId。
     * 关键逻辑说明：MQTT 规范要求 Packet Identifier 不能为 0，因此循环到 0 时重置为 1。
     */
    public int nextPacketId() {
        int candidate = nextPacketId.updateAndGet(current -> current >= 65535 ? 1 : current + 1);
        return candidate == 0 ? 1 : candidate;
    }
}
