/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.net.mqtt.internal.MqttPacketReader;
import net.hasor.neta.codec.net.mqtt.internal.MqttPacketRules;
import net.hasor.neta.codec.net.mqtt.internal.MqttVariableByteInteger;
import net.hasor.neta.codec.net.mqtt.message.*;

/**
 * Decodes raw {@link ByteBuf} bytes into {@link MqttMessage} control packets.
 * <p>
 * The receive queue is treated as the accumulation buffer, no separate framing stage
 * exists. Each round reads the fixed header and the Remaining Length from the head of
 * the queue, waits until the whole packet is available, and only then parses and emits
 * it. A packet that exceeds {@link #DEFAULT_MAX_PACKET_LENGTH} is rejected with a
 * Packet Too Large error before its payload has even arrived.
 * <p>
 * The protocol version of the connection is taken from the CONNECT packet and stored in
 * a {@link MqttContext}, later packets are parsed with it. When this side is the client
 * no CONNECT arrives, the version is then read from that context, where the
 * {@link MqttEncoder} stored it. Packets that violate the
 * syntax of their version fail with an {@link MqttException}. The unhandled receive
 * error closes the channel. Do not clear this exception to resume the connection.
 * <p>
 * <b>Typical pipeline placement:</b>
 * <pre>
 *   ctx.addLast("mqtt", new MqttDuplex());
 *   // or individually:
 *   ctx.addLastDecoder("mqttDecoder", new MqttDecoder());
 *   ctx.addLastEncoder("mqttEncoder", new MqttEncoder());
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttEncoder
 * @see MqttDuplex
 * @see MqttMessage
 */
public class MqttDecoder implements ProtoHandler<ByteBuf, MqttMessage> {
    /** Default upper bound for the size of one packet, including its fixed header. */
    public static final int DEFAULT_MAX_PACKET_LENGTH = 8 * 1024 * 1024;

    private final int         maxPacketLength;
    private final MqttVersion defaultVersion;
    private       MqttContext mqtt;
    private       MqttMessage pending;

    /**
     * Creates a decoder with a {@link #DEFAULT_MAX_PACKET_LENGTH} packet limit.
     */
    public MqttDecoder() {
        this(DEFAULT_MAX_PACKET_LENGTH);
    }

    /**
     * Creates a decoder with the given packet limit.
     * @param maxPacketLength maximum size of one packet, including its fixed header
     */
    public MqttDecoder(int maxPacketLength) {
        this(MqttVersion.MQTT_3_1_1, maxPacketLength);
    }

    public MqttDecoder(MqttVersion defaultVersion) {
        this(defaultVersion, DEFAULT_MAX_PACKET_LENGTH);
    }

    public MqttDecoder(MqttVersion defaultVersion, int maxPacketLength) {
        this.defaultVersion = java.util.Objects.requireNonNull(defaultVersion, "defaultVersion");
        if (maxPacketLength < 2) {
            throw new IllegalArgumentException("maxPacketLength must be at least 2.");
        }

        this.maxPacketLength = maxPacketLength;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<MqttMessage> dst) throws Throwable {
        boolean progress = false;
        if (this.pending != null) {
            if (!dst.hasSlot() || !dst.offerMessage(this.pending)) {
                return ProtoStatus.Next;
            }
            this.pending = null;
            // The re-offered message reaches downstream this round, so the round counts as progress.
            progress = true;
        }

        if (this.mqtt == null) {
            this.mqtt = context == null ? new MqttContext() : MqttContext.get(context);
        }

        // An empty transport buffer contributes no packet bytes, even when it arrives alone at EOF.
        while (src.hasMore() && src.peekMessage().readableBytes() == 0) {
            src.skipMessage(1);
            progress = true;
        }

        try (QueueByteBuf in = ByteBufUtils.queueBuffer(src)) {
            while (dst.hasSlot()) {
                int readable = in.readableBytes();
                if (readable < 2) {
                    break;
                }

                int first = in.getUInt8(0);
                MqttMessageType type = MqttMessageType.of((first >>> 4) & 0x0F);
                if (type == null) {
                    // The packet boundary is still readable, but the frame cannot be skipped safely.
                    throw MqttException.malformed("packet type " + ((first >>> 4) & 0x0F) + " is reserved");
                }
                MqttVersion negotiated = this.mqtt.getVersion();
                MqttVersion version = negotiated != null ? negotiated : this.defaultVersion;
                if (!type.isAllowedIn(version)) {
                    throw MqttException.malformed("AUTH packet is only defined by MQTT 5.0");
                }

                MqttVariableByteInteger.Decoded remaining = MqttVariableByteInteger.read(in, 1, readable);
                if (remaining == null) {
                    break;
                }

                int frameLength = 1 + remaining.getSize() + remaining.getValue();
                if (frameLength > this.maxPacketLength) {
                    throw MqttException.packetTooLarge("packet length " + frameLength + " exceeds " + this.maxPacketLength);
                }
                if (readable < frameLength) {
                    break;
                }

                MqttMessage message;
                try {
                    int flags = first & 0x0F;
                    if (!type.isValidFlags(flags)) {
                        throw MqttException.malformed("invalid fixed header flags 0x" + Integer.toHexString(flags) + " for " + type + " packet");
                    }
                    message = decodePacket(in, type, flags, remaining, version);
                } catch (MqttException e) {
                    // Drop the bad frame so that the pipeline does not see it again after the error.
                    in.skipReadableBytes(frameLength);
                    in.markReader();
                    throw e;
                }

                boolean accepted = false;
                try {
                    accepted = dst.offerMessage(message);
                } catch (RuntimeException | Error failure) {
                    message.release();
                    throw failure;
                }
                if (!accepted) {
                    // The queue did not take the message; consume the bytes now and
                    // re-offer the message from pending next round. Leaving the bytes
                    // in the queue would decode the same frame twice.
                    in.skipReadableBytes(frameLength);
                    in.markReader();
                    progress = true;
                    this.pending = message;
                    break;
                }

                in.skipReadableBytes(frameLength);
                in.markReader();
                progress = true;
            }
        }
        return progress ? ProtoStatus.Next : ProtoStatus.Stop;
    }

    /**
     * Releases the buffered packet when the channel closes.
     */
    @Override
    public void onClose(ProtoContext context) {
        this.mqtt = null;
        MqttMessage held = this.pending;
        this.pending = null;
        if (held != null) {
            held.release();
        }
    }

    private MqttMessage decodePacket(QueueByteBuf in, MqttMessageType type, int flags, MqttVariableByteInteger.Decoded remaining, MqttVersion version) {
        MqttPacketReader reader = new MqttPacketReader(in, 1 + remaining.getSize(), remaining.getValue());
        boolean v5 = version.hasProperties();
        AbstractMqttMessage message = switch (type) {
            case CONNECT -> readConnect(reader);
            case CONNACK -> readConnAck(reader, v5);
            case PUBLISH -> readPublish(reader, flags, v5);
            case PUBACK -> readReason(reader, new MqttPubAckMessage(), v5);
            case PUBREC -> readReason(reader, new MqttPubRecMessage(), v5);
            case PUBREL -> readReason(reader, new MqttPubRelMessage(), v5);
            case PUBCOMP -> readReason(reader, new MqttPubCompMessage(), v5);
            case SUBSCRIBE -> readSubscribe(reader, v5);
            case SUBACK -> readSubAck(reader, v5);
            case UNSUBSCRIBE -> readUnsubscribe(reader, v5);
            case UNSUBACK -> readUnsubAck(reader, v5);
            case PINGREQ, PINGRESP -> new MqttPingMessage(type);
            case DISCONNECT -> readReason(reader, new MqttDisconnectMessage(), v5);
            case AUTH -> readReason(reader, new MqttAuthMessage(), v5);
        };

        try {
            reader.expectConsumed(type.name());
            message.setRemainingLength(remaining.getValue());
            // CONNECT itself defines the version, including the rule for Remaining Length.
            MqttVersion effective = message instanceof MqttConnectMessage connect ? connect.getVersion() : version;
            if (effective.hasProperties() && !remaining.isMinimal()) {
                throw MqttException.malformed("non-minimal Remaining Length");
            }
            MqttPacketRules.validate(message, effective);
            if (type == MqttMessageType.CONNECT) {
                this.mqtt.setVersion(effective);
            }
            return message;
        } catch (RuntimeException | Error error) {
            message.release();
            throw error;
        }
    }

    private MqttConnectMessage readConnect(MqttPacketReader reader) {
        String protocolName = reader.readUtf8();
        int protocolLevel = reader.readUInt8();
        MqttVersion version = MqttVersion.fromProtocol(protocolName, protocolLevel);
        if (version == null) {
            throw MqttException.malformed("unsupported protocol name '" + protocolName + "' with level " + protocolLevel);
        }

        int connectFlags = reader.readUInt8();
        if ((connectFlags & 0x01) != 0) {
            throw MqttException.malformed("reserved connect flag is set");
        }

        boolean willFlag = (connectFlags & 0x04) != 0;
        int willQosCode = (connectFlags >>> 3) & 0x03;
        boolean willRetain = (connectFlags & 0x20) != 0;
        boolean passwordFlag = (connectFlags & 0x40) != 0;
        boolean userNameFlag = (connectFlags & 0x80) != 0;
        if (willQosCode == 0x03) {
            throw MqttException.malformed("will QoS must not be 3");
        }
        if (!willFlag && (willQosCode != 0 || willRetain)) {
            throw MqttException.malformed("will QoS and will retain must be 0 without a will flag");
        }
        int keepAlive = reader.readUInt16();
        MqttProperties properties = version.hasProperties() ? MqttProperties.readFrom(reader, MqttMessageType.CONNECT, false) : null;

        MqttConnectMessage message = new MqttConnectMessage();
        message.setVersion(version);
        message.setClientId(reader.readUtf8());
        message.setCleanSession((connectFlags & 0x02) != 0);
        message.setKeepAlive(keepAlive);
        message.setProperties(properties);
        if (willFlag) {
            if (version.hasProperties()) {
                message.setWillProperties(MqttProperties.readFrom(reader, MqttMessageType.CONNECT, true));
            }
            message.setWillTopic(reader.readUtf8());
            message.setWillPayload(reader.readBytes(reader.readUInt16()));
            message.setWillQos(MqttQoS.of(willQosCode));
            message.setWillRetain(willRetain);
        }
        if (userNameFlag) {
            message.setUserName(reader.readUtf8());
        }
        if (passwordFlag) {
            message.setPassword(reader.readBytes(reader.readUInt16()));
        }

        return message;
    }

    private MqttConnAckMessage readConnAck(MqttPacketReader reader, boolean v5) {
        int ackFlags = reader.readUInt8();
        if ((ackFlags & 0xFE) != 0) {
            throw MqttException.malformed("reserved connect acknowledge flags are set");
        }

        MqttConnAckMessage message = new MqttConnAckMessage();
        message.setSessionPresent((ackFlags & 0x01) != 0);
        if (v5) {
            message.setReasonCode(MqttReasonCode.of(MqttMessageType.CONNACK, reader.readUInt8()));
            message.setProperties(MqttProperties.readFrom(reader, MqttMessageType.CONNACK, false));
        } else {
            message.setReasonCode(connAckReturnCode(reader.readUInt8()));
        }
        return message;
    }

    private MqttPublishMessage readPublish(MqttPacketReader reader, int flags, boolean v5) {
        boolean dup = (flags & 0x08) != 0;
        MqttQoS qos = MqttQoS.of((flags >>> 1) & 0x03);
        boolean retain = (flags & 0x01) != 0;
        String topic = reader.readUtf8();
        int packetId = qos != MqttQoS.AT_MOST_ONCE ? reader.readUInt16() : -1;
        MqttProperties properties = v5 ? MqttProperties.readFrom(reader, MqttMessageType.PUBLISH, false) : null;

        MqttPublishMessage message = new MqttPublishMessage(qos);
        message.setDup(dup);
        message.setRetain(retain);
        message.setTopic(topic);
        message.setPacketId(packetId);
        message.setProperties(properties);
        // The payload is a zero-copy view over the receive queue; it lives as long as the message.
        message.setPayload(reader.readSlice(reader.remaining()));
        return message;
    }

    private AbstractMqttReasonMessage readReason(MqttPacketReader reader, AbstractMqttReasonMessage message, boolean v5) {
        if (message instanceof AbstractMqttPublishReply reply) {
            reply.setPacketId(reader.readUInt16());
        }
        if (v5 && reader.remaining() > 0) {
            MqttMessageType type = message.getMessageType();
            message.setReasonCode(MqttReasonCode.of(type, reader.readUInt8()));
            if (reader.remaining() > 0 || type == MqttMessageType.AUTH) {
                message.setProperties(MqttProperties.readFrom(reader, type, false));
            }
        }
        return message;
    }

    private MqttSubscribeMessage readSubscribe(MqttPacketReader reader, boolean v5) {
        MqttSubscribeMessage message = new MqttSubscribeMessage();
        message.setPacketId(reader.readUInt16());
        if (v5) {
            message.setProperties(MqttProperties.readFrom(reader, MqttMessageType.SUBSCRIBE, false));
        }

        while (reader.remaining() > 0) {
            String topic = reader.readUtf8();
            int options = reader.readUInt8();
            MqttSubscribeMessage.Entry entry = new MqttSubscribeMessage.Entry();
            entry.setTopic(topic);
            entry.setOptions(options);
            message.getSubscriptions().add(entry);
        }

        return message;
    }

    private MqttSubAckMessage readSubAck(MqttPacketReader reader, boolean v5) {
        MqttSubAckMessage message = new MqttSubAckMessage();
        message.setPacketId(reader.readUInt16());
        if (v5) {
            message.setProperties(MqttProperties.readFrom(reader, MqttMessageType.SUBACK, false));
        }

        while (reader.remaining() > 0) {
            int code = reader.readUInt8();
            message.getReturnCodes().add(code);
        }
        return message;
    }

    private MqttUnsubscribeMessage readUnsubscribe(MqttPacketReader reader, boolean v5) {
        MqttUnsubscribeMessage message = new MqttUnsubscribeMessage();
        message.setPacketId(reader.readUInt16());
        if (v5) {
            message.setProperties(MqttProperties.readFrom(reader, MqttMessageType.UNSUBSCRIBE, false));
        }

        while (reader.remaining() > 0) {
            message.getTopicFilters().add(reader.readUtf8());
        }

        return message;
    }

    private MqttUnsubAckMessage readUnsubAck(MqttPacketReader reader, boolean v5) {
        MqttUnsubAckMessage message = new MqttUnsubAckMessage();
        message.setPacketId(reader.readUInt16());
        if (v5) {
            message.setProperties(MqttProperties.readFrom(reader, MqttMessageType.UNSUBACK, false));
            while (reader.remaining() > 0) {
                message.getReturnCodes().add(reader.readUInt8());
            }
        }
        return message;
    }

    private static MqttReasonCode connAckReturnCode(int returnCode) {
        return switch (returnCode) {
            case 0x00 -> MqttReasonCode.SUCCESS;
            case 0x01 -> MqttReasonCode.UNSUPPORTED_PROTOCOL_VERSION;
            case 0x02 -> MqttReasonCode.CLIENT_IDENTIFIER_NOT_VALID;
            case 0x03 -> MqttReasonCode.SERVER_UNAVAILABLE;
            case 0x04 -> MqttReasonCode.BAD_USER_NAME_OR_PASSWORD;
            case 0x05 -> MqttReasonCode.NOT_AUTHORIZED;
            default -> throw MqttException.malformed("invalid CONNACK return code");
        };
    }
}
