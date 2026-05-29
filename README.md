# codex-mqtt-server

`codex-mqtt-server` 是基于 Spring Boot 自研的轻量 MQTT Broker。
它只负责 MQTT TCP 监听、CONNECT/PUBLISH/SUBSCRIBE/DISCONNECT 协议处理、
Topic 订阅路由、客户端连接管理和遗嘱消息触发，不处理任何设备业务语义。

## MQTT Broker 概念

MQTT Broker 是所有 MQTT 客户端之间的中心转发节点，核心职责是：

- 接受客户端 TCP 连接。
- 校验 CONNECT 报文并维护会话。
- 接收客户端发布的 PUBLISH 消息。
- 依据 Topic Filter 找到订阅者并转发消息。
- 在异常断链时根据遗嘱消息执行离线广播。

在本系统中，Broker 不做登录认证、数据解密、命令业务和 Redis 状态管理，这些都属于 `codex-mqtt-client` 的职责。

## 为什么不使用 EMQX

本项目明确要求 Broker 能力由 Spring Boot 工程自研实现，因此没有接入 EMQX、Moquette 或其它外部 Broker。这样做的目的有两个：

- 保持协议层、路由层和业务层边界完全可控，方便按项目要求扩展。
- 让 `codex-mqtt-client` 与 `codex-mqtt-server` 在统一技术栈下协同演进，而不是依赖外部中间件黑盒行为。

## Spring Boot 实现 Broker 原理

- `transport/MqttTcpServer`
  启动后监听 `0.0.0.0:1883`，接受新的 TCP 连接。
- `transport/ClientConnection`
  为每个客户端维护独立的读取循环、保活检测和出站写流。
- `handler/MqttPacketDecoder`
  将 MQTT 字节流解析为 CONNECT、PUBLISH、SUBSCRIBE、DISCONNECT 等协议对象。
- `broker/BrokerLifecycleService`
  负责非匿名校验、clientId 唯一性校验、会话注册和遗嘱触发。
- `broker/SubscriptionRegistry`
  维护 Topic Filter 订阅表。
- `broker/BrokerRoutingService`
  依据 Topic 把消息路由给匹配的订阅者。

## MQTT 协议处理流程

1. 客户端发起 TCP 连接。
2. Broker 读取第一帧 CONNECT。
3. 校验用户名密码、clientId 唯一性以及非匿名约束。
4. 成功后回写 CONNACK。
5. 客户端可发送 SUBSCRIBE 建立订阅关系。
6. 客户端发送 PUBLISH 时，Broker 将消息转成内部消息模型。
7. 路由器按 Topic Filter 匹配订阅者并转发。
8. 客户端发送 DISCONNECT 时做优雅下线；异常断开时触发遗嘱消息。

## Topic 路由机制

- Broker 不理解 `/auth/login/{deviceId}`、`/device/data/{deviceId}` 等 Topic 的业务含义。
- Broker 仅依据订阅过滤器执行匹配。
- 支持 MQTT `+` 与 `#` 通配。
- 路由时按 `min(发布 QoS, 订阅 QoS)` 计算最终投递 QoS。
- 对 QoS1 上行消息会回 PUBACK。

## codex-mqtt-client 接入方式

`codex-mqtt-client` 通过 Spring Integration MQTT 连接本服务：

- Broker 地址：`tcp://localhost:1883`
- 默认用户名：`admin`
- 默认密码：`123456`
- 默认 QoS：`1`
- 自动重连：开启

客户端推荐订阅以下 Topic：

- `/auth/login/+`
- `/device/data/+`
- `/device/online/+`
- `/device/offline/+`

## 端口说明

- MQTT TCP 监听端口：`1883`

该服务关闭了 Spring Boot Web 容器，只保留 Broker TCP 监听，因此运行时核心入口就是 MQTT 1883 端口。

## 启动方式

前置条件：

- JDK 17+
- Maven 3.8+

启动命令：

```bash
mvn clean package
mvn spring-boot:run
```

## 系统边界说明

- 该服务不处理设备登录认证、AES 解密和业务命令语义。
- 该服务不写入 Redis 业务数据。
- 该服务不依赖 EMQX、Moquette、Mica 或其它外部 Broker。
- 该服务只负责协议解析、连接管理、Topic 路由和遗嘱消息转发。
