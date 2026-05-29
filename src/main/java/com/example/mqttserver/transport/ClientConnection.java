package com.example.mqttserver.transport;

import com.example.mqttserver.broker.BrokerLifecycleService;
import com.example.mqttserver.config.BrokerProperties;
import com.example.mqttserver.handler.ConnectPacketHandler;
import com.example.mqttserver.handler.DisconnectPacketHandler;
import com.example.mqttserver.handler.MqttPacketDecoder;
import com.example.mqttserver.handler.PublishPacketHandler;
import com.example.mqttserver.handler.SubscribePacketHandler;
import com.example.mqttserver.model.BrokerClientSession;
import com.example.mqttserver.model.MqttConnectPacket;
import com.example.mqttserver.model.MqttPublishPacket;
import com.example.mqttserver.model.MqttSubscribePacket;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 功能描述：封装单个 MQTT 客户端的 TCP 连接生命周期、协议解析和报文回写能力。
 * 使用场景：ServerSocket 接受新连接后，为每个 Socket 创建一个 ClientConnection 在线程池中独立运行。
 * 模块归属：传输层模块。
 */
public class ClientConnection implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ClientConnection.class);

    private final Socket socket;
    private final BrokerProperties brokerProperties;
    private final MqttPacketDecoder mqttPacketDecoder;
    private final ConnectPacketHandler connectPacketHandler;
    private final PublishPacketHandler publishPacketHandler;
    private final SubscribePacketHandler subscribePacketHandler;
    private final DisconnectPacketHandler disconnectPacketHandler;
    private final MqttPacketWriter mqttPacketWriter;
    private final BrokerLifecycleService brokerLifecycleService;
    private final Consumer<ClientConnection> onClosed;
    private final Instant acceptedAt;

    private volatile boolean running;
    private volatile boolean gracefulDisconnect;
    private volatile BrokerClientSession session;
    private volatile OutputStream outputStream;

    /**
     * 功能说明：构造单个客户端连接的运行上下文并注入所需的协议处理器。
     * 参数说明：各参数分别表示底层 Socket、Broker 配置、解码器、处理器、写出器和关闭回调。
     * 返回值说明：构造器无返回值，用于在线程池中创建新的连接任务。
     * 关键逻辑说明：连接对象本身不依赖 Spring 生命周期，由 TCP Server 在 accept 时按需创建。
     */
    public ClientConnection(Socket socket,
                            BrokerProperties brokerProperties,
                            MqttPacketDecoder mqttPacketDecoder,
                            ConnectPacketHandler connectPacketHandler,
                            PublishPacketHandler publishPacketHandler,
                            SubscribePacketHandler subscribePacketHandler,
                            DisconnectPacketHandler disconnectPacketHandler,
                            MqttPacketWriter mqttPacketWriter,
                            BrokerLifecycleService brokerLifecycleService,
                            Consumer<ClientConnection> onClosed) {
        this.socket = socket;
        this.brokerProperties = brokerProperties;
        this.mqttPacketDecoder = mqttPacketDecoder;
        this.connectPacketHandler = connectPacketHandler;
        this.publishPacketHandler = publishPacketHandler;
        this.subscribePacketHandler = subscribePacketHandler;
        this.disconnectPacketHandler = disconnectPacketHandler;
        this.mqttPacketWriter = mqttPacketWriter;
        this.brokerLifecycleService = brokerLifecycleService;
        this.onClosed = onClosed;
        this.acceptedAt = Instant.now();
        this.running = true;
    }

    /**
     * 功能说明：返回当前 TCP 连接的远端地址。
     * 参数说明：无参数，直接从底层 Socket 获取远端地址。
     * 返回值说明：返回客户端发起连接时的网络地址。
     * 关键逻辑说明：Broker 准入日志和排障日志都需要输出该地址。
     */
    public SocketAddress getRemoteAddress() {
        return socket.getRemoteSocketAddress();
    }

    /**
     * 功能说明：将已经通过 CONNECT 校验的会话绑定到当前连接。
     * 参数说明：session 为 Broker 创建的客户端会话对象。
     * 返回值说明：无返回值，会话会保存在连接内供后续路由和保活使用。
     * 关键逻辑说明：只有通过 CONNECT 校验后才会绑定会话，从而确保未鉴权连接无法参与路由。
     */
    public void bindSession(BrokerClientSession session) {
        this.session = session;
        this.session.touch();
    }

    /**
     * 功能说明：获取当前连接绑定的 Broker 会话。
     * 参数说明：无参数，直接返回内存中的会话对象。
     * 返回值说明：连接尚未通过 CONNECT 校验时返回 null。
     * 关键逻辑说明：Broker 的连接管理和路由都会先检查该会话是否存在。
     */
    public BrokerClientSession getSession() {
        return session;
    }

    /**
     * 功能说明：获取当前连接绑定的 clientId。
     * 参数说明：无参数，直接读取当前会话中的 clientId。
     * 返回值说明：若尚未建立会话则返回 null。
     * 关键逻辑说明：该方法便于路由与订阅逻辑在 transport 层快速识别连接所有者。
     */
    public String getClientId() {
        return session == null ? null : session.getClientId();
    }

    /**
     * 功能说明：标记当前连接为优雅断开。
     * 参数说明：无参数，通常在收到 DISCONNECT 报文后调用。
     * 返回值说明：无返回值，只更新连接内部状态。
     * 关键逻辑说明：优雅断开会阻止遗嘱消息触发，避免误报设备离线。
     */
    public void markGracefulDisconnect() {
        this.gracefulDisconnect = true;
    }

    /**
     * 功能说明：在其它线程检测到连接异常时主动关闭底层 Socket。
     * 参数说明：reason 为关闭原因，用于日志记录。
     * 返回值说明：无返回值，实际清理由连接主循环 finally 统一收口。
     * 关键逻辑说明：路由线程写出失败时无法直接管理会话，因此这里只负责触发 Socket 中断。
     */
    public void closeUnexpected(String reason) {
        log.warn("Closing MQTT connection unexpectedly. clientId={}, reason={}", getClientId(), reason);
        try {
            closeTransport();
        } catch (IOException ex) {
            log.debug("Socket close raised secondary exception. clientId={}, error={}", getClientId(), ex.getMessage());
        }
    }

    /**
     * 功能说明：关闭底层 TCP 连接并结束主循环。
     * 参数说明：无参数，由断链处理器或 Broker 关闭流程调用。
     * 返回值说明：无返回值，Socket 关闭后连接线程会自然退出。
     * 关键逻辑说明：统一修改 running 标志并关闭 Socket，可同时打断阻塞中的 read 操作。
     */
    public void closeTransport() throws IOException {
        running = false;
        socket.close();
    }

    /**
     * 功能说明：向客户端回写 CONNACK 报文。
     * 参数说明：sessionPresent 表示会话标识位；returnCode 表示 MQTT 连接返回码。
     * 返回值说明：无返回值，报文会通过当前连接的输出流发送。
     * 关键逻辑说明：所有写出方法都做同步保护，避免路由线程与连接线程并发写流造成报文交叉。
     */
    public synchronized void sendConnAck(boolean sessionPresent, int returnCode) throws IOException {
        ensureOutputReady();
        mqttPacketWriter.writeConnAck(outputStream, sessionPresent, returnCode);
    }

    /**
     * 功能说明：向客户端回写 SUBACK 报文。
     * 参数说明：packetId 为原始 SUBSCRIBE 报文标识；grantedQos 为授权 QoS 列表。
     * 返回值说明：无返回值，客户端收到后即可确认订阅结果。
     * 关键逻辑说明：写出成功后会刷新会话活跃时间，避免长时间仅订阅场景被误判超时。
     */
    public synchronized void sendSubAck(int packetId, java.util.List<Integer> grantedQos) throws IOException {
        ensureOutputReady();
        mqttPacketWriter.writeSubAck(outputStream, packetId, grantedQos);
        touchSession();
    }

    /**
     * 功能说明：向客户端回写 PUBACK 报文。
     * 参数说明：packetId 为被确认的 QoS1 上行报文标识。
     * 返回值说明：无返回值，客户端收到后可确认 Broker 已接收消息。
     * 关键逻辑说明：QoS1 上行链路依赖 PUBACK 结束一次发布事务。
     */
    public synchronized void sendPubAck(int packetId) throws IOException {
        ensureOutputReady();
        mqttPacketWriter.writePubAck(outputStream, packetId);
        touchSession();
    }

    /**
     * 功能说明：向客户端推送路由后的 MQTT PUBLISH 报文。
     * 参数说明：topic 为投递主题；mqttMessage 为要发送的 MQTT 消息对象。
     * 返回值说明：无返回值，消息写出后由客户端侧继续消费。
     * 关键逻辑说明：QoS1 下发时会自动从当前会话申请新的 packetId。
     */
    public synchronized void sendPublish(String topic, MqttMessage mqttMessage) throws IOException {
        ensureOutputReady();
        Integer packetId = mqttMessage.getQos() > 0 && session != null ? session.nextPacketId() : null;
        mqttPacketWriter.writePublish(outputStream, topic, mqttMessage, packetId);
        touchSession();
    }

    /**
     * 功能说明：向客户端回写 PINGRESP 报文。
     * 参数说明：无参数，由收到 PINGREQ 时自动调用。
     * 返回值说明：无返回值，客户端收到后会继续保持当前连接。
     * 关键逻辑说明：保活应答成功也应刷新会话活跃时间。
     */
    public synchronized void sendPingResp() throws IOException {
        ensureOutputReady();
        mqttPacketWriter.writePingResp(outputStream);
        touchSession();
    }

    /**
     * 功能说明：启动当前连接的 MQTT 报文读取和处理主循环。
     * 参数说明：无参数，作为线程池任务运行。
     * 返回值说明：无返回值，线程结束时会自动清理会话与连接资源。
     * 关键逻辑说明：通过 socket timeout 周期性醒来检查 CONNECT 超时和 keepalive 超时。
     */
    @Override
    public void run() {
        String disconnectReason = "socket closed";
        try (Socket ignoredSocket = socket;
             InputStream inputStream = new BufferedInputStream(socket.getInputStream());
             OutputStream localOutputStream = new BufferedOutputStream(socket.getOutputStream())) {
            this.outputStream = localOutputStream;
            socket.setSoTimeout(brokerProperties.idleScanIntervalMillis());

            while (running) {
                try {
                    MqttPacketDecoder.DecodedPacket decodedPacket =
                        mqttPacketDecoder.readPacket(inputStream, brokerProperties.maxPayloadBytes());
                    handlePacket(decodedPacket);
                    touchSession();
                } catch (SocketTimeoutException ex) {
                    if (isConnectTimedOut()) {
                        disconnectReason = "connect timeout";
                        break;
                    }
                    if (isKeepAliveTimedOut()) {
                        disconnectReason = "keepalive timeout";
                        break;
                    }
                }
            }
        } catch (EOFException ex) {
            disconnectReason = "peer closed connection";
        } catch (IOException ex) {
            disconnectReason = ex.getMessage();
            log.warn("MQTT connection loop terminated with IO error. remoteAddress={}, error={}",
                getRemoteAddress(), ex.getMessage());
        } finally {
            running = false;
            brokerLifecycleService.handleDisconnected(this, gracefulDisconnect, disconnectReason);
            onClosed.accept(this);
        }
    }

    private void handlePacket(MqttPacketDecoder.DecodedPacket decodedPacket) throws IOException {
        if (session == null && decodedPacket.packetType() != 1) {
            throw new IOException("MQTT connection must send CONNECT as the first packet");
        }

        switch (decodedPacket.packetType()) {
            case 1 -> {
                MqttConnectPacket packet = mqttPacketDecoder.decodeConnect(decodedPacket);
                connectPacketHandler.handle(this, packet);
            }
            case 3 -> {
                MqttPublishPacket packet = mqttPacketDecoder.decodePublish(decodedPacket);
                publishPacketHandler.handle(this, packet);
            }
            case 4 -> {
                int packetId = mqttPacketDecoder.decodePubAckPacketId(decodedPacket);
                log.debug("Received PUBACK from client. clientId={}, packetId={}", getClientId(), packetId);
            }
            case 8 -> {
                MqttSubscribePacket packet = mqttPacketDecoder.decodeSubscribe(decodedPacket);
                subscribePacketHandler.handle(this, packet);
            }
            case 12 -> sendPingResp();
            case 14 -> disconnectPacketHandler.handle(this);
            default -> throw new IOException("Unsupported MQTT packet type: " + decodedPacket.packetType());
        }
    }

    private boolean isConnectTimedOut() {
        return session == null
            && Duration.between(acceptedAt, Instant.now()).getSeconds() >= brokerProperties.connectTimeoutSeconds();
    }

    private boolean isKeepAliveTimedOut() {
        if (session == null || session.getKeepAliveSeconds() <= 0) {
            return false;
        }
        long timeoutMillis = Math.round(session.getKeepAliveSeconds() * 1500.0);
        return Duration.between(session.getLastSeenAt(), Instant.now()).toMillis() >= timeoutMillis;
    }

    private void ensureOutputReady() throws IOException {
        if (outputStream == null) {
            throw new IOException("MQTT connection output stream is not ready");
        }
    }

    private void touchSession() {
        if (session != null) {
            session.touch();
        }
    }
}
