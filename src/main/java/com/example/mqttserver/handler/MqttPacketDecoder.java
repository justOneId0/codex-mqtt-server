package com.example.mqttserver.handler;

import com.example.mqttserver.model.LastWillMessage;
import com.example.mqttserver.model.MqttConnectPacket;
import com.example.mqttserver.model.MqttPublishPacket;
import com.example.mqttserver.model.MqttSubscribePacket;
import com.example.mqttserver.model.SubscriptionRequest;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;

/**
 * 功能描述：负责按 MQTT 3.1.1 规则解析 TCP 字节流，输出 Broker 可理解的协议对象。
 * 使用场景：每个客户端连接线程在收到原始字节流后，先通过该解码器识别报文类型和内容。
 * 模块归属：协议处理模块。
 */
@Component
public class MqttPacketDecoder {

    /**
     * 功能说明：从输入流中读取下一帧 MQTT 报文。
     * 参数说明：inputStream 为当前连接的 TCP 输入流；maxPayloadBytes 为允许的最大报文大小。
     * 返回值说明：返回包含报文类型、标志位和原始 body 的解码结果。
     * 关键逻辑说明：先读取固定报头，再按可变长度字段读取 Remaining Length 对应字节数。
     */
    public DecodedPacket readPacket(InputStream inputStream, int maxPayloadBytes) throws IOException {
        int fixedHeader = inputStream.read();
        if (fixedHeader == -1) {
            throw new EOFException("Socket closed by peer");
        }

        int remainingLength = readRemainingLength(inputStream);
        if (remainingLength > maxPayloadBytes) {
            throw new IOException("MQTT packet exceeds broker max payload");
        }

        byte[] body = inputStream.readNBytes(remainingLength);
        if (body.length != remainingLength) {
            throw new EOFException("Incomplete MQTT packet body");
        }
        return new DecodedPacket(fixedHeader >> 4, fixedHeader & 0x0F, body);
    }

    /**
     * 功能说明：把固定报头为 CONNECT 的报文 body 解析成连接对象。
     * 参数说明：decodedPacket 为 readPacket 读取出的原始 CONNECT 帧。
     * 返回值说明：返回解析后的 CONNECT 报文模型。
     * 关键逻辑说明：解析 clientId、keepalive、用户名密码以及遗嘱消息等关键字段。
     */
    public MqttConnectPacket decodeConnect(DecodedPacket decodedPacket) throws IOException {
        ByteArrayInputStream inputStream = new ByteArrayInputStream(decodedPacket.body());
        String protocolName = readUtf(inputStream);
        int protocolLevel = readUnsignedByte(inputStream);
        int connectFlags = readUnsignedByte(inputStream);
        int keepAliveSeconds = readUnsignedShort(inputStream);

        if (!"MQTT".equals(protocolName) || protocolLevel != 4) {
            throw new IOException("Unsupported MQTT protocol version");
        }

        String clientId = readUtf(inputStream);
        boolean willFlag = (connectFlags & 0x04) != 0;
        boolean willRetain = (connectFlags & 0x20) != 0;
        int willQos = (connectFlags >> 3) & 0x03;
        boolean passwordFlag = (connectFlags & 0x40) != 0;
        boolean usernameFlag = (connectFlags & 0x80) != 0;

        LastWillMessage lastWillMessage = null;
        if (willFlag) {
            String willTopic = readUtf(inputStream);
            byte[] willPayload = readBinary(inputStream);
            lastWillMessage = new LastWillMessage(willTopic, willPayload, willQos, willRetain);
        }

        String username = usernameFlag ? readUtf(inputStream) : null;
        String password = passwordFlag ? readUtf(inputStream) : null;
        return new MqttConnectPacket(clientId, username, password, keepAliveSeconds, lastWillMessage);
    }

    /**
     * 功能说明：把固定报头为 PUBLISH 的报文 body 解析成发布对象。
     * 参数说明：decodedPacket 为 readPacket 读取出的原始 PUBLISH 帧。
     * 返回值说明：返回解析后的发布报文模型。
     * 关键逻辑说明：从固定报头提取 DUP/QoS/Retain，再从 variable header 读取 topic 与 packetId。
     */
    public MqttPublishPacket decodePublish(DecodedPacket decodedPacket) throws IOException {
        ByteArrayInputStream inputStream = new ByteArrayInputStream(decodedPacket.body());
        String topic = readUtf(inputStream);
        int qos = (decodedPacket.flags() >> 1) & 0x03;
        boolean retain = (decodedPacket.flags() & 0x01) != 0;
        boolean dup = (decodedPacket.flags() & 0x08) != 0;
        Integer packetId = qos > 0 ? readUnsignedShort(inputStream) : null;
        byte[] payload = inputStream.readAllBytes();
        return new MqttPublishPacket(topic, payload, qos, retain, packetId, dup);
    }

    /**
     * 功能说明：把固定报头为 SUBSCRIBE 的报文 body 解析成订阅对象。
     * 参数说明：decodedPacket 为 readPacket 读取出的原始 SUBSCRIBE 帧。
     * 返回值说明：返回解析后的订阅报文模型。
     * 关键逻辑说明：一个 SUBSCRIBE 报文可携带多个 topic filter，因此需要循环读取到输入结束。
     */
    public MqttSubscribePacket decodeSubscribe(DecodedPacket decodedPacket) throws IOException {
        if (decodedPacket.flags() != 0x02) {
            throw new IOException("Invalid MQTT SUBSCRIBE flags");
        }

        ByteArrayInputStream inputStream = new ByteArrayInputStream(decodedPacket.body());
        int packetId = readUnsignedShort(inputStream);
        List<SubscriptionRequest> subscriptions = new ArrayList<>();
        while (inputStream.available() > 0) {
            String topicFilter = readUtf(inputStream);
            int requestedQos = readUnsignedByte(inputStream) & 0x03;
            subscriptions.add(new SubscriptionRequest(topicFilter, requestedQos));
        }
        if (subscriptions.isEmpty()) {
            throw new IOException("MQTT SUBSCRIBE packet is empty");
        }
        return new MqttSubscribePacket(packetId, subscriptions);
    }

    /**
     * 功能说明：解析 PUBACK 报文中的 Packet Identifier。
     * 参数说明：decodedPacket 为 readPacket 读取出的原始 PUBACK 帧。
     * 返回值说明：返回客户端确认的 packetId。
     * 关键逻辑说明：Broker 当前只做日志与兼容处理，不对 PUBACK 做持久化追踪。
     */
    public int decodePubAckPacketId(DecodedPacket decodedPacket) throws IOException {
        ByteArrayInputStream inputStream = new ByteArrayInputStream(decodedPacket.body());
        return readUnsignedShort(inputStream);
    }

    private int readRemainingLength(InputStream inputStream) throws IOException {
        int multiplier = 1;
        int value = 0;
        int digit;
        do {
            digit = inputStream.read();
            if (digit == -1) {
                throw new EOFException("Unexpected EOF when reading MQTT remaining length");
            }
            value += (digit & 0x7F) * multiplier;
            multiplier *= 128;
            if (multiplier > 128 * 128 * 128 * 128) {
                throw new IOException("Invalid MQTT remaining length");
            }
        } while ((digit & 0x80) != 0);
        return value;
    }

    private int readUnsignedByte(InputStream inputStream) throws IOException {
        int value = inputStream.read();
        if (value == -1) {
            throw new EOFException("Unexpected EOF when reading MQTT byte");
        }
        return value;
    }

    private int readUnsignedShort(InputStream inputStream) throws IOException {
        int msb = readUnsignedByte(inputStream);
        int lsb = readUnsignedByte(inputStream);
        return (msb << 8) | lsb;
    }

    private String readUtf(InputStream inputStream) throws IOException {
        int length = readUnsignedShort(inputStream);
        byte[] data = inputStream.readNBytes(length);
        if (data.length != length) {
            throw new EOFException("Unexpected EOF when reading MQTT UTF-8 field");
        }
        return new String(data, StandardCharsets.UTF_8);
    }

    private byte[] readBinary(InputStream inputStream) throws IOException {
        int length = readUnsignedShort(inputStream);
        byte[] data = inputStream.readNBytes(length);
        if (data.length != length) {
            throw new EOFException("Unexpected EOF when reading MQTT binary field");
        }
        return data;
    }

    /**
     * 功能描述：表示 MQTT 固定报头解码后的基础结果。
     * 使用场景：连接线程先用该对象判断报文类型，再调用具体解码方法得到强类型模型。
     * 模块归属：协议处理模块。
     */
    public record DecodedPacket(int packetType, int flags, byte[] body) {
    }
}
