/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.net.mqtt.internal.MqttPacketRules;
import net.hasor.neta.codec.net.mqtt.internal.MqttUtf8;
import net.hasor.neta.codec.net.mqtt.internal.MqttVariableByteInteger;
import net.hasor.neta.codec.net.mqtt.message.*;

/**
 * Encodes {@link MqttMessage} control packets into raw {@link ByteBuf} bytes.
 * <p>
 * The variable header and payload of a message are measured first, then the packet
 * is written into a single buffer from {@link ProtoContext#byteBufAllocator()}. The
 * payload of a {@link MqttPublishMessage} is written straight from the message.
 * <p>
 * The version a packet is written with comes from its {@link MqttContext}: a CONNECT
 * packet uses the version carried by the message, every other packet follows the
 * version recorded for the connection. This way the packets a server sends back
 * automatically use the version of the client. Messages that violate the rules of
 * that version fail with an {@link MqttException} and are dropped from the send queue.
 * <p>
 * A message belongs to the encoder once it leaves the send queue: it is released right
 * after its packet was written, a message that still waits for a slot downstream is not
 * touched.
 * <p>
 * <b>Typical pipeline placement:</b>
 * <pre>
 *   ctx.addLastEncoder("mqttEncoder", new MqttEncoder());
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttDecoder
 * @see MqttDuplex
 * @see MqttMessage
 */
public class MqttEncoder implements ProtoHandler<MqttMessage, ByteBuf> {

    private final MqttVersion defaultVersion;

    /**
     * Creates an encoder that defaults to MQTT 3.1.1.
     */
    public MqttEncoder() {
        this(MqttVersion.MQTT_3_1_1);
    }

    /**
     * Creates an encoder with the given default version, used before a version is
     * known for the connection.
     * @param defaultVersion the default version
     */
    public MqttEncoder(MqttVersion defaultVersion) {
        if (defaultVersion == null) {
            throw new IllegalArgumentException("defaultVersion must not be null");
        }

        this.defaultVersion = defaultVersion;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<MqttMessage> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        boolean hasAny = false;
        while (src.hasMore()) {
            if (!dst.hasSlot()) {
                return hasAny ? ProtoStatus.Next : ProtoStatus.Stop;
            }

            MqttMessage message = src.peekMessage();
            if (message == null) {
                src.takeMessage();
                continue;
            }

            ByteBuf output = null;
            try {
                MqttVersion version = resolveVersion(context, message);
                output = encode(context, message, version);
                if (!dst.offerMessage(output)) {
                    // A shared queue may lose its last slot after the check; keep the message in sndUp.
                    output.release();
                    return hasAny ? ProtoStatus.Next : ProtoStatus.Stop;
                }
                output = null; // The downstream queue owns the buffer.
                if (message instanceof MqttConnectMessage && context != null) {
                    MqttContext.get(context).setVersion(version);
                }
            } catch (RuntimeException | Error failure) {
                // The message cannot be encoded; drop it so the pipeline does not see it again.
                if (output != null) {
                    output.release();
                }
                src.takeMessage();
                message.release();
                throw failure;
            }

            // The packet is written, the encoder owns the message from here on and releases
            // it together with the payload of a PUBLISH.
            src.takeMessage();
            message.release();
            hasAny = true;
        }

        // An empty MQTT queue still has to drive lower layers, e.g. TLS close_notify.
        return ProtoStatus.Next;
    }

    private ByteBuf encode(ProtoContext context, MqttMessage message, MqttVersion version) {
        MqttPacketRules.validate(message, version);
        int flags = message instanceof MqttPublishMessage pub ? publishFlags(pub) : message.getMessageType().getFlags();
        int length = bodyLength(message, version);
        int size = MqttVariableByteInteger.encodedSize(length);
        if (size == 0) {
            throw MqttException.packetTooLarge("remaining length out of range");
        }

        ByteBuf output = newBuffer(context, 1 + size + length);
        try {
            output.writeByte((byte) ((message.getMessageType().getCode() << 4) | flags));
            MqttVariableByteInteger.write(output, length);
            writeBody(output, message, version);
            output.markWriter();
            return output;
        } catch (RuntimeException | Error failure) {
            output.release();
            throw failure;
        }
    }

    private MqttVersion resolveVersion(ProtoContext context, MqttMessage message) {
        if (message.getMessageType() == MqttMessageType.CONNECT) {
            MqttVersion version = ((MqttConnectMessage) message).getVersion();
            return version == null ? this.defaultVersion : version;
        }

        MqttContext mqttContext = context == null ? null : MqttContext.find(context);
        if (mqttContext != null && mqttContext.getVersion() != null) {
            return mqttContext.getVersion();
        }
        return this.defaultVersion;
    }

    private static ByteBuf newBuffer(ProtoContext context, int capacity) {
        ByteBufAllocator allocator = context != null ? context.byteBufAllocator() : ByteBufAllocator.DEFAULT;
        return allocator.buffer(capacity, capacity);
    }

    private static int publishFlags(MqttPublishMessage message) {
        MqttQoS qos = message.getQos();
        return (message.isDup() ? 0x08 : 0x00) | (qos.getCode() << 1) | (message.isRetain() ? 0x01 : 0x00);
    }

    private int bodyLength(MqttMessage message, MqttVersion version) {
        if (message instanceof MqttConnectMessage connect) {
            return connectLength(connect, version);
        }
        if (message instanceof MqttConnAckMessage connAck) {
            int length = 2;
            if (version.hasProperties()) {
                length += propertiesLength(connAck.getProperties());
            }
            return length;
        }
        if (message instanceof MqttPublishMessage publish) {
            return publishLength(publish, version);
        }
        if (message instanceof AbstractMqttReasonMessage reply) {
            int length = reply instanceof AbstractMqttPublishReply ? 2 : 0;
            if (hasReason(reply, version)) {
                length += 1;
                if (!isEmpty(reply.getProperties())) {
                    length += propertiesLength(reply.getProperties());
                }
            }
            return length;
        }

        if (message instanceof MqttSubscribeMessage subscribe) {
            int length = 2;
            if (version.hasProperties()) {
                length += propertiesLength(subscribe.getProperties());
            }
            for (MqttSubscribeMessage.Entry entry : subscribe.getSubscriptions()) {
                length += 2 + MqttUtf8.encodedLength(entry.getTopic()) + 1;
            }
            return length;
        }
        if (message instanceof MqttSubAckMessage subAck) {
            int length = 2;
            if (version.hasProperties()) {
                length += propertiesLength(subAck.getProperties());
            }
            length += subAck.getReturnCodes().size();
            return length;
        }
        if (message instanceof MqttUnsubscribeMessage unsubscribe) {
            int length = 2;
            if (version.hasProperties()) {
                length += propertiesLength(unsubscribe.getProperties());
            }
            for (String topicFilter : unsubscribe.getTopicFilters()) {
                length += 2 + MqttUtf8.encodedLength(topicFilter);
            }
            return length;
        }
        if (message instanceof MqttUnsubAckMessage unsubAck) {
            int length = 2;
            if (version.hasProperties()) {
                length += propertiesLength(unsubAck.getProperties()) + unsubAck.getReturnCodes().size();
            }
            return length;
        }
        if (message instanceof MqttPingMessage) {
            return 0;
        }
        throw new IllegalStateException("unknown message type.");
    }

    private int connectLength(MqttConnectMessage connect, MqttVersion version) {
        // On input the broker must be able to return CONNACK 0x02 (MQTT-3.1.3-8).
        if (version == MqttVersion.MQTT_3_1_1 && StringUtils.isEmpty(connect.getClientId()) && !connect.isCleanSession()) {
            throw new MqttException(MqttReasonCode.CLIENT_IDENTIFIER_NOT_VALID, "empty client ID requires Clean Session");
        }
        int length = 2 + MqttUtf8.encodedLength(version.getProtocolName());
        length += 1 + 1 + 2;
        if (version.hasProperties()) {
            length += propertiesLength(connect.getProperties());
        }

        length += 2 + MqttUtf8.encodedLength(connect.getClientId());
        if (connect.hasWill()) {
            if (version.hasProperties()) {
                length += propertiesLength(connect.getWillProperties());
            }
            length += 2 + MqttUtf8.encodedLength(connect.getWillTopic());
            length += 2 + bytesLength(connect.getWillPayload());
        }
        if (connect.getUserName() != null) {
            length += 2 + MqttUtf8.encodedLength(connect.getUserName());
        }
        if (connect.getPassword() != null) {
            length += 2 + connect.getPassword().length;
        }
        return length;
    }

    private int publishLength(MqttPublishMessage publish, MqttVersion version) {
        int length = 2 + MqttUtf8.encodedLength(publish.getTopic());
        if (publish.getQos() != MqttQoS.AT_MOST_ONCE) {
            length += 2;
        }
        if (version.hasProperties()) {
            length += propertiesLength(publish.getProperties());
        }

        ByteBuf payload = publish.getPayload();
        length += payload == null ? 0 : payload.readableBytes();
        return length;
    }

    private static boolean hasReason(AbstractMqttReasonMessage reply, MqttVersion version) {
        return version.hasProperties() && (reply.getReasonCode().getCode() != 0 || !isEmpty(reply.getProperties()));
    }

    private void writeBody(ByteBuf output, MqttMessage message, MqttVersion version) {
        if (message instanceof MqttConnectMessage connect) {
            writeConnect(output, connect, version);
            return;
        }
        if (message instanceof MqttConnAckMessage connAck) {
            output.writeByte((byte) (connAck.isSessionPresent() ? 0x01 : 0x00));
            if (version.hasProperties()) {
                output.writeByte((byte) connAck.getReasonCode().getCode());
                writeProperties(output, connAck.getProperties());
            } else {
                output.writeByte((byte) connectReturnValue(connAck));
            }
            return;
        }
        if (message instanceof MqttPublishMessage publish) {
            writeUtf8(output, publish.getTopic());
            if (publish.getQos() != MqttQoS.AT_MOST_ONCE) {
                output.writeInt16((short) publish.getPacketId());
            }
            if (version.hasProperties()) {
                writeProperties(output, publish.getProperties());
            }
            writePayload(output, publish.getPayload());
            return;
        }
        if (message instanceof AbstractMqttReasonMessage reply) {
            if (reply instanceof AbstractMqttPublishReply ack) {
                output.writeInt16((short) ack.getPacketId());
            }
            if (hasReason(reply, version)) {
                output.writeByte((byte) reply.getReasonCode().getCode());
                if (!isEmpty(reply.getProperties())) {
                    writeProperties(output, reply.getProperties());
                }
            }
            return;
        }

        if (message instanceof MqttSubscribeMessage subscribe) {
            output.writeInt16((short) subscribe.getPacketId());
            if (version.hasProperties()) {
                writeProperties(output, subscribe.getProperties());
            }
            for (MqttSubscribeMessage.Entry entry : subscribe.getSubscriptions()) {
                writeUtf8(output, entry.getTopic());
                output.writeByte((byte) entry.getOptions());
            }
            return;
        }
        if (message instanceof MqttSubAckMessage subAck) {
            output.writeInt16((short) subAck.getPacketId());
            if (version.hasProperties()) {
                writeProperties(output, subAck.getProperties());
            }
            for (int code : subAck.getReturnCodes()) {
                output.writeByte((byte) code);
            }
            return;
        }
        if (message instanceof MqttUnsubscribeMessage unsubscribe) {
            output.writeInt16((short) unsubscribe.getPacketId());
            if (version.hasProperties()) {
                writeProperties(output, unsubscribe.getProperties());
            }
            for (String topicFilter : unsubscribe.getTopicFilters()) {
                writeUtf8(output, topicFilter);
            }
            return;
        }
        if (message instanceof MqttUnsubAckMessage unsubAck) {
            output.writeInt16((short) unsubAck.getPacketId());
            if (version.hasProperties()) {
                writeProperties(output, unsubAck.getProperties());
                for (int code : unsubAck.getReturnCodes()) {
                    output.writeByte((byte) code);
                }
            }
            return;
        }
        if (message instanceof MqttPingMessage) {
            return;
        }
        throw new IllegalStateException("unknown message type.");
    }

    private void writeConnect(ByteBuf output, MqttConnectMessage connect, MqttVersion version) {
        writeUtf8(output, version.getProtocolName());
        output.writeByte((byte) version.getProtocolLevel());

        int connectFlags = 0x00;
        if (connect.isCleanSession()) {
            connectFlags |= 0x02;
        }
        boolean will = connect.hasWill();
        if (will) {
            connectFlags |= 0x04;
            connectFlags |= connect.getWillQos().getCode() << 3;
            if (connect.isWillRetain()) {
                connectFlags |= 0x20;
            }
        }
        if (connect.getPassword() != null) {
            connectFlags |= 0x40;
        }
        if (connect.getUserName() != null) {
            connectFlags |= 0x80;
        }
        output.writeByte((byte) connectFlags);
        output.writeInt16((short) connect.getKeepAlive());

        if (version.hasProperties()) {
            writeProperties(output, connect.getProperties());
        }
        writeUtf8(output, connect.getClientId());
        if (will) {
            if (version.hasProperties()) {
                writeProperties(output, connect.getWillProperties());
            }
            writeUtf8(output, connect.getWillTopic());
            byte[] willPayload = connect.getWillPayload();
            output.writeInt16((short) bytesLength(willPayload));
            if (willPayload != null) {
                output.writeBytes(willPayload, 0, willPayload.length);
            }
        }
        if (connect.getUserName() != null) {
            writeUtf8(output, connect.getUserName());
        }
        if (connect.getPassword() != null) {
            byte[] password = connect.getPassword();
            output.writeInt16((short) password.length);
            output.writeBytes(password, 0, password.length);
        }
    }

    private static void writeUtf8(ByteBuf output, String text) {
        int length = MqttUtf8.encodedLength(text);
        output.writeInt16((short) length);
        if (length > 0) {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            output.writeBytes(bytes, 0, bytes.length);
        }
    }

    private static void writeProperties(ByteBuf output, MqttProperties properties) {
        if (properties == null || properties.isEmpty()) {
            output.writeByte((byte) 0x00);
        } else {
            properties.writeTo(output);
        }
    }

    private static void writePayload(ByteBuf output, ByteBuf payload) {
        if (payload != null && payload.readableBytes() > 0) {
            payload.getBuffer(0, output, payload.readableBytes());
        }
    }

    private static int propertiesLength(MqttProperties properties) {
        return properties == null || properties.isEmpty() ? 1 : properties.encodedLength();
    }

    private static int bytesLength(byte[] bytes) {
        return bytes == null ? 0 : bytes.length;
    }

    private static boolean isEmpty(MqttProperties properties) {
        return properties == null || properties.isEmpty();
    }

    private static int connectReturnValue(MqttConnAckMessage connAck) {
        return switch (connAck.getReasonCode() == null ? MqttReasonCode.SUCCESS : connAck.getReasonCode()) {
            case SUCCESS -> 0x00;
            case UNSUPPORTED_PROTOCOL_VERSION -> 0x01;
            case CLIENT_IDENTIFIER_NOT_VALID -> 0x02;
            case SERVER_UNAVAILABLE -> 0x03;
            case BAD_USER_NAME_OR_PASSWORD -> 0x04;
            case NOT_AUTHORIZED -> 0x05;
            default -> throw MqttException.malformed("reason code " + connAck.getReasonCode() + " cannot be represented by MQTT 3.x");
        };
    }
}
