package com.example.mqttserver.broker;

import com.example.mqttserver.transport.ClientConnection;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.stereotype.Service;

/**
 * 功能描述：维护当前在线 MQTT 连接注册表，保证 clientId 唯一并支持快速查找连接。
 * 使用场景：CONNECT 成功后注册连接，路由消息和断链清理时都通过该注册表定位目标连接。
 * 模块归属：Broker 核心模块。
 */
@Service
public class BrokerSessionRegistry {

    private final ConcurrentMap<String, ClientConnection> connections = new ConcurrentHashMap<>();

    /**
     * 功能说明：按 clientId 注册一条新的在线连接。
     * 参数说明：clientId 为 MQTT 客户端唯一标识；connection 为对应的 TCP 连接包装对象。
     * 返回值说明：返回 true 表示注册成功，false 表示已有同名 clientId 在线。
     * 关键逻辑说明：Broker 通过 putIfAbsent 实现 clientId 原子唯一性校验。
     */
    public boolean register(String clientId, ClientConnection connection) {
        return connections.putIfAbsent(clientId, connection) == null;
    }

    /**
     * 功能说明：根据 clientId 查询当前在线连接。
     * 参数说明：clientId 为要查找的 MQTT 客户端标识。
     * 返回值说明：返回可选的连接对象，不存在时为空。
     * 关键逻辑说明：消息路由和管理操作统一通过该方法获取当前连接句柄。
     */
    public Optional<ClientConnection> getConnection(String clientId) {
        return Optional.ofNullable(connections.get(clientId));
    }

    /**
     * 功能说明：从注册表中移除已断开的连接。
     * 参数说明：clientId 为待移除的客户端标识；connection 为当前断链对应的连接对象。
     * 返回值说明：无返回值，匹配成功时会删除注册关系。
     * 关键逻辑说明：使用 remove(key, value) 可避免误删已经被新连接替换的同名 clientId。
     */
    public void unregister(String clientId, ClientConnection connection) {
        connections.remove(clientId, connection);
    }

    /**
     * 功能说明：返回所有当前在线连接的快照集合。
     * 参数说明：无参数，直接读取内存注册表中的当前值。
     * 返回值说明：返回当前在线连接集合视图。
     * 关键逻辑说明：Broker 关闭时需要遍历所有连接并主动释放底层 Socket。
     */
    public Collection<ClientConnection> allConnections() {
        return connections.values();
    }
}
