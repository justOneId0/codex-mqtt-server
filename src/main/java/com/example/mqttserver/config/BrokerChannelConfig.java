package com.example.mqttserver.config;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.messaging.MessageChannel;

/**
 * 功能描述：定义 Broker 内部消息通道和 TCP 处理线程池，支撑协议层与路由层解耦。
 * 使用场景：PUBLISH 和 SUBSCRIBE 事件进入 Broker 内部后，通过这些基础设施转给核心服务处理。
 * 模块归属：配置模块。
 */
@Configuration
public class BrokerChannelConfig {

    /**
     * 功能说明：创建内部发布消息通道，承接来自协议层的 PUBLISH 事件。
     * 参数说明：无参数，由 Spring 容器管理消息流转。
     * 返回值说明：返回同步直连通道，确保发布消息尽快进入路由器。
     * 关键逻辑说明：Broker 内部无需跨线程排队时，DirectChannel 可以降低额外调度开销。
     */
    @Bean
    public MessageChannel brokerPublishChannel() {
        return new DirectChannel();
    }

    /**
     * 功能说明：创建内部订阅消息通道，承接 SUBSCRIBE 注册事件。
     * 参数说明：无参数，由 Spring 容器托管该消息通道。
     * 返回值说明：返回 Broker 订阅注册通道。
     * 关键逻辑说明：协议层只产出订阅事件，具体订阅表维护由后续服务完成。
     */
    @Bean
    public MessageChannel brokerSubscribeChannel() {
        return new DirectChannel();
    }

    /**
     * 功能说明：创建 Broker TCP 连接处理线程池。
     * 参数说明：无参数，直接创建缓存型线程池处理连接生命周期。
     * 返回值说明：返回可复用的执行器实例，关闭容器时自动 shutdown。
     * 关键逻辑说明：MQTT 连接数具有波动性，缓存线程池比固定线程池更适合当前轻量 Broker。
     */
    @Bean(destroyMethod = "shutdown")
    public ExecutorService brokerWorkerPool() {
        return Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("codex-mqtt-broker-" + thread.getId());
            return thread;
        });
    }
}
