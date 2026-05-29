package com.example.mqttserver.transport;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.springframework.stereotype.Component;

/**
 * 功能描述：负责把 Broker 内部对象编码成标准 MQTT 二进制报文并写回 TCP 连接。
 * 使用场景：CONNACK、SUBACK、PUBLISH、PUBACK 和 PINGRESP 等出站报文都经由该类编码。
 * 模块归属：传输层模块。
 */
@Component
public class MqttPacketWriter {

    /**
     * 功能说明：向客户端回写 CONNACK 报文。
     * 参数说明：outputStream 为目标输出流；sessionPresent 表示会话存在标志；returnCode 为连接返回码。
     * 返回值说明：无返回值，报文会直接写入底层 TCP 流。
     * 关键逻辑说明：当前 Broker 不维护持久会话，因此 sessionPresent 固定为 false。
     */
    public void writeConnAck(OutputStream outputStream, boolean sessionPresent, int returnCode) throws IOException {
        outputStream.write(0x20);
        outputStream.write(0x02);
        outputStream.write(sessionPresent ? 0x01 : 0x00);
        outputStream.write(returnCode);
        outputStream.flush();
    }

    /**
     * 功能说明：向客户端回写 SUBACK 报文。
     * 参数说明：outputStream 为目标输出流；packetId 为订阅请求标识；grantedQos 为授权 QoS 列表。
     * 返回值说明：无返回值，客户端可据此确认订阅是否建立成功。
     * 关键逻辑说明：SUBACK 负载顺序必须与 SUBSCRIBE 中的 topic filter 顺序保持一致。
     */
    public void writeSubAck(OutputStream outputStream, int packetId, List<Integer> grantedQos) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeShort(body, packetId);
        for (Integer qos : grantedQos) {
            body.write(qos);
        }
        writePacket(outputStream, 0x90, body.toByteArray());
    }

    /**
     * 功能说明：向客户端回写 PUBACK 报文。
     * 参数说明：outputStream 为目标输出流；packetId 为被确认的上行发布报文标识。
     * 返回值说明：无返回值，客户端收到后即可确认 QoS1 上行已被 Broker 接收。
     * 关键逻辑说明：当前 Broker 收到 QoS1 上行后立即回 ACK，不做额外持久化队列。
     */
    public void writePubAck(OutputStream outputStream, int packetId) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeShort(body, packetId);
        writePacket(outputStream, 0x40, body.toByteArray());
    }

    /**
     * 功能说明：向客户端发送 MQTT PUBLISH 报文。
     * 参数说明：outputStream 为目标输出流；topic 为目标主题；mqttMessage 为要发送的 MQTT 消息对象；packetId 为 QoS1 场景下的报文标识。
     * 返回值说明：无返回值，报文写入成功后客户端会异步接收。
     * 关键逻辑说明：固定报头中的 QoS 和 retain 标志由 MqttMessage 决定，保持 Broker 路由后的真实投递属性。
     */
    public void writePublish(OutputStream outputStream,
                             String topic,
                             MqttMessage mqttMessage,
                             Integer packetId) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeUtf(body, topic);
        if (mqttMessage.getQos() > 0) {
            if (packetId == null || packetId == 0) {
                throw new IOException("QoS1 publish requires a non-zero packet id");
            }
            writeShort(body, packetId);
        }
        body.write(mqttMessage.getPayload());

        int fixedHeader = 0x30 | (mqttMessage.getQos() << 1);
        if (mqttMessage.isRetained()) {
            fixedHeader |= 0x01;
        }
        writePacket(outputStream, fixedHeader, body.toByteArray());
    }

    /**
     * 功能说明：向客户端回写 PINGRESP 报文。
     * 参数说明：outputStream 为目标输出流。
     * 返回值说明：无返回值，客户端收到后会维持连接活性。
     * 关键逻辑说明：PINGRESP 没有 variable header 和 payload，因此 remaining length 固定为 0。
     */
    public void writePingResp(OutputStream outputStream) throws IOException {
        outputStream.write(0xD0);
        outputStream.write(0x00);
        outputStream.flush();
    }

    private void writePacket(OutputStream outputStream, int fixedHeader, byte[] body) throws IOException {
        outputStream.write(fixedHeader);
        writeRemainingLength(outputStream, body.length);
        outputStream.write(body);
        outputStream.flush();
    }

    private void writeRemainingLength(OutputStream outputStream, int value) throws IOException {
        int remaining = value;
        do {
            int digit = remaining % 128;
            remaining = remaining / 128;
            if (remaining > 0) {
                digit |= 0x80;
            }
            outputStream.write(digit);
        } while (remaining > 0);
    }

    private void writeShort(OutputStream outputStream, int value) throws IOException {
        outputStream.write((value >> 8) & 0xFF);
        outputStream.write(value & 0xFF);
    }

    private void writeUtf(OutputStream outputStream, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeShort(outputStream, bytes.length);
        outputStream.write(bytes);
    }
}
