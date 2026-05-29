package com.example.mqttserver.transport;

import com.example.mqttserver.broker.BrokerLifecycleService;
import com.example.mqttserver.config.BrokerProperties;
import com.example.mqttserver.handler.ConnectPacketHandler;
import com.example.mqttserver.handler.DisconnectPacketHandler;
import com.example.mqttserver.handler.MqttPacketDecoder;
import com.example.mqttserver.handler.PublishPacketHandler;
import com.example.mqttserver.handler.SubscribePacketHandler;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * 功能描述：封装 Broker 的 ServerSocket 生命周期，负责监听 1883 端口并接收新连接。
 * 使用场景：Spring Boot 启动完成后自动启动该组件，从而把 MQTT TCP 监听暴露给外部客户端。
 * 模块归属：传输层模块。
 */
@Component
public class MqttTcpServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(MqttTcpServer.class);

    private final BrokerProperties brokerProperties;
    private final ExecutorService brokerWorkerPool;
    private final MqttPacketDecoder mqttPacketDecoder;
    private final ConnectPacketHandler connectPacketHandler;
    private final PublishPacketHandler publishPacketHandler;
    private final SubscribePacketHandler subscribePacketHandler;
    private final DisconnectPacketHandler disconnectPacketHandler;
    private final MqttPacketWriter mqttPacketWriter;
    private final BrokerLifecycleService brokerLifecycleService;
    private final Set<ClientConnection> activeConnections;

    private volatile boolean running;
    private volatile ServerSocket serverSocket;

    /**
     * 功能说明：装配 Broker TCP 监听所需的配置、线程池和协议处理组件。
     * 参数说明：各参数分别负责配置读取、线程调度、报文解码、处理以及连接生命周期管理。
     * 返回值说明：构造器无返回值，由 Spring 创建 TCP 服务组件。
     * 关键逻辑说明：每个连接共享同一套处理器与解码器，但拥有独立的 transport 上下文。
     */
    public MqttTcpServer(BrokerProperties brokerProperties,
                         ExecutorService brokerWorkerPool,
                         MqttPacketDecoder mqttPacketDecoder,
                         ConnectPacketHandler connectPacketHandler,
                         PublishPacketHandler publishPacketHandler,
                         SubscribePacketHandler subscribePacketHandler,
                         DisconnectPacketHandler disconnectPacketHandler,
                         MqttPacketWriter mqttPacketWriter,
                         BrokerLifecycleService brokerLifecycleService) {
        this.brokerProperties = brokerProperties;
        this.brokerWorkerPool = brokerWorkerPool;
        this.mqttPacketDecoder = mqttPacketDecoder;
        this.connectPacketHandler = connectPacketHandler;
        this.publishPacketHandler = publishPacketHandler;
        this.subscribePacketHandler = subscribePacketHandler;
        this.disconnectPacketHandler = disconnectPacketHandler;
        this.mqttPacketWriter = mqttPacketWriter;
        this.brokerLifecycleService = brokerLifecycleService;
        this.activeConnections = ConcurrentHashMap.newKeySet();
    }

    /**
     * 功能说明：启动 ServerSocket 并开始异步接收 MQTT 连接。
     * 参数说明：无参数，由 Spring 生命周期在应用启动时调用。
     * 返回值说明：无返回值，成功后 Broker 会持续监听配置端口。
     * 关键逻辑说明：accept 主循环单独提交到线程池，不阻塞 Spring 主线程启动流程。
     */
    @Override
    public void start() {
        if (running) {
            return;
        }
        try {
            ServerSocket server = new ServerSocket();
            server.setReuseAddress(true);
            server.bind(new InetSocketAddress(brokerProperties.host(), brokerProperties.port()));
            this.serverSocket = server;
            this.running = true;
            brokerWorkerPool.submit(this::acceptLoop);
            log.info("MQTT broker listening on {}:{}", brokerProperties.host(), brokerProperties.port());
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to start MQTT TCP server", ex);
        }
    }

    /**
     * 功能说明：停止 ServerSocket 并关闭全部已接收的客户端连接。
     * 参数说明：无参数，由 Spring 生命周期在应用关闭时调用。
     * 返回值说明：无返回值，停止后 Broker 不再接受新连接。
     * 关键逻辑说明：先关闭监听端口，再逐个关闭已存在连接，避免新的连接继续进入。
     */
    @Override
    public void stop() {
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ex) {
                log.debug("Broker server socket close raised secondary exception: {}", ex.getMessage());
            }
        }
        for (ClientConnection activeConnection : activeConnections) {
            try {
                activeConnection.closeTransport();
            } catch (IOException ex) {
                log.debug("Closing active MQTT connection raised secondary exception: {}", ex.getMessage());
            }
        }
        activeConnections.clear();
    }

    /**
     * 功能说明：返回当前 TCP 服务是否处于运行状态。
     * 参数说明：无参数，直接读取内部 running 标志。
     * 返回值说明：返回 true 表示监听线程已启动。
     * 关键逻辑说明：SmartLifecycle 通过该状态避免重复启动或重复停止。
     */
    @Override
    public boolean isRunning() {
        return running;
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                ClientConnection clientConnection = new ClientConnection(
                    socket,
                    brokerProperties,
                    mqttPacketDecoder,
                    connectPacketHandler,
                    publishPacketHandler,
                    subscribePacketHandler,
                    disconnectPacketHandler,
                    mqttPacketWriter,
                    brokerLifecycleService,
                    activeConnections::remove);
                activeConnections.add(clientConnection);
                brokerWorkerPool.submit(clientConnection);
            } catch (IOException ex) {
                if (running) {
                    log.warn("MQTT broker accept loop terminated unexpectedly: {}", ex.getMessage());
                }
            }
        }
    }
}
