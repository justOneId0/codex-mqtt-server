package com.example.mqttserver;

import com.example.mqttserver.config.BrokerProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * 功能描述：轻量 MQTT Broker 启动类，负责装配 TCP 监听、协议解析与路由核心。
 * 使用场景：部署 `codex-mqtt-server` 时由 JVM 启动，作为本系统唯一的 MQTT Broker 入口。
 * 模块归属：应用启动模块。
 */
@SpringBootApplication
@EnableConfigurationProperties(BrokerProperties.class)
public class MqttServerApplication {

    /**
     * 功能说明：启动 Spring Boot 容器并拉起自研 Broker 监听线程。
     * 参数说明：args 为启动参数，可在部署时覆盖端口和鉴权配置。
     * 返回值说明：无返回值，进程启动后持续提供 MQTT TCP 服务。
     * 关键逻辑说明：TCP 监听的生命周期交给 Spring Bean 管理，主函数只负责引导容器。
     */
    public static void main(String[] args) {
        SpringApplication.run(MqttServerApplication.class, args);
    }
}
