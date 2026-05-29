package com.example.mqttserver.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 功能描述：集中承载 Broker 的端口、认证、超时和报文大小配置。
 * 使用场景：Spring Boot 启动时将 `application.yml` 中的 broker 配置绑定成统一对象。
 * 模块归属：配置模块。
 */
@ConfigurationProperties(prefix = "broker")
public record BrokerProperties(String host,
                               int port,
                               int connectTimeoutSeconds,
                               int idleScanIntervalMillis,
                               int maxPayloadBytes,
                               boolean allowAnonymous,
                               String username,
                               String password) {
}
