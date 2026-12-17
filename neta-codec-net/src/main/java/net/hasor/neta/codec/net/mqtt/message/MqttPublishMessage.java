/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.net.mqtt.MqttFixedHeader;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttQoS;

/**
 * PUBLISH packet: publishes an application message.
 * <p>
 * The payload is a {@link ByteBuf} that belongs to the message. The decoder fills it
 * with a zero-copy view over the receive queue, the encoder writes it straight to the
 * outgoing buffer. Releasing the message releases the payload, a consumer that passes
 * the payload on without copying it has to {@link #retain()} the message first.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttPublishMessage extends AbstractMqttMessage {
    private String         topic;
    private int            packetId = -1;
    private MqttProperties properties;
    private ByteBuf        payload;

    /**
     * Creates an empty PUBLISH packet.
     * @param qos QoS level of the message
     */
    public MqttPublishMessage(MqttQoS qos) {
        super(new MqttFixedHeader(MqttMessageType.PUBLISH, false, qos, false, 0));
    }

    /**
     * Creates an empty QoS 0 PUBLISH packet.
     */
    public MqttPublishMessage() {
        this(MqttQoS.AT_MOST_ONCE);
    }

    /**
     * Returns the topic the message is published to.
     * @return the topic
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Sets the topic the message is published to.
     * @param topic the topic
     */
    public void setTopic(String topic) {
        this.topic = topic;
    }

    /**
     * Returns whether the DUP flag is set, marking a re-delivery of a QoS 1 or QoS 2 message.
     * @return whether the DUP flag is set
     */
    public boolean isDup() {
        return getFixedHeader().dup();
    }

    /**
     * Sets the DUP flag, marking a re-delivery of a QoS 1 or QoS 2 message.
     * @param dup whether the DUP flag is set
     */
    public void setDup(boolean dup) {
        MqttFixedHeader header = getFixedHeader();
        if (header.messageType() != MqttMessageType.PUBLISH) {
            throw new IllegalStateException("DUP is only defined for PUBLISH.");
        }
        setFixedHeader(new MqttFixedHeader(header.messageType(), dup, header.qos(), header.retain(), header.remainingLength()));
    }

    /**
     * Returns the QoS level of the message.
     * @return the QoS level
     */
    public MqttQoS getQos() {
        return getFixedHeader().qos();
    }

    /**
     * Sets the QoS level of the message.
     * @param qos the QoS level
     */
    public void setQos(MqttQoS qos) {
        MqttFixedHeader header = getFixedHeader();
        setFixedHeader(new MqttFixedHeader(header.messageType(), header.dup(), qos, header.retain(), header.remainingLength()));
    }

    /**
     * Returns whether the RETAIN flag is set.
     * @return whether the RETAIN flag is set
     */
    public boolean isRetain() {
        return getFixedHeader().retain();
    }

    /**
     * Sets the RETAIN flag.
     * @param retain whether the RETAIN flag is set
     */
    public void setRetain(boolean retain) {
        MqttFixedHeader header = getFixedHeader();
        setFixedHeader(new MqttFixedHeader(header.messageType(), header.dup(), header.qos(), retain, header.remainingLength()));
    }

    /**
     * Returns the Packet Identifier. Only QoS 1 and QoS 2 messages carry one.
     * @return the Packet Identifier, or {@code -1} when the message has none
     */
    public int getPacketId() {
        return packetId;
    }

    /**
     * Sets the Packet Identifier. Only QoS 1 and QoS 2 messages carry one.
     * @param packetId the Packet Identifier, or {@code -1} for none
     */
    public void setPacketId(int packetId) {
        this.packetId = packetId;
    }

    /**
     * Returns the properties of the message, MQTT 5.0 only.
     * @return the properties, or {@code null} when there are none
     */
    public MqttProperties getProperties() {
        return properties;
    }

    /**
     * Sets the properties of the message, MQTT 5.0 only.
     * @param properties the properties, or {@code null} for none
     */
    public void setProperties(MqttProperties properties) {
        this.properties = properties;
    }

    /**
     * Returns the payload of the message.
     * @return the payload, or {@code null} when the message was released
     */
    public ByteBuf getPayload() {
        return payload;
    }

    /**
     * Sets the payload of the message. The message takes ownership of the buffer.
     * @param payload the payload, or {@code null} for an empty one
     */
    public void setPayload(ByteBuf payload) {
        if (this.payload != null && this.payload != payload) {
            this.payload.release();
        }
        this.payload = payload;
    }

    @Override
    protected void releasePayload() {
        if (this.payload != null) {
            this.payload.release();
            this.payload = null;
        }
    }

    @Override
    public String toString() {
        return "MqttPublishMessage{dup=" + isDup() + ", qos=" + getQos() + ", retain=" + isRetain()//
                + ", topic=" + topic + ", packetId=" + packetId + ", payload=" + (payload == null ? "released" : payload.readableBytes() + " bytes") + "}";
    }
}
