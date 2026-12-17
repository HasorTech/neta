/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.bytebuf.AbstractReferenceHolder;
import net.hasor.neta.codec.net.mqtt.MqttFixedHeader;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttQoS;

/**
 * Base class of the MQTT control packets.
 * <p>
 * It holds the {@link MqttFixedHeader} and the reference count. A subclass that owns a
 * buffer overrides {@link #releasePayload()} to release it when the last reference
 * is given up.
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttMessage
 */
public abstract class AbstractMqttMessage extends AbstractReferenceHolder implements MqttMessage {
    private MqttFixedHeader header;

    /**
     * Creates a message with the default fixed header of its packet type.
     * @param messageType packet type
     */
    protected AbstractMqttMessage(MqttMessageType messageType) {
        this(new MqttFixedHeader(messageType, false, MqttQoS.AT_MOST_ONCE, false, 0));
    }

    /**
     * Creates a message with the given fixed header.
     * @param header fixed header
     */
    protected AbstractMqttMessage(MqttFixedHeader header) {
        this.header = header;
    }

    /**
     * Returns the fixed header of the packet.
     * @return the fixed header
     */
    @Override
    public MqttFixedHeader getFixedHeader() {
        return header;
    }

    /** Records the original wire length. Encoding always computes a fresh length. */
    public final void setRemainingLength(int length) {
        MqttFixedHeader h = this.header;
        this.header = new MqttFixedHeader(h.messageType(), h.dup(), h.qos(), h.retain(), length);
    }

    protected final void setFixedHeader(MqttFixedHeader header) {
        this.header = header;
    }

    @Override
    public final MqttMessageType getMessageType() {
        return header.messageType();
    }

    @Override
    public MqttMessage retain() {
        super.retain();
        return this;
    }

    @Override
    public MqttMessage retain(int increment) {
        super.retain(increment);
        return this;
    }

    @Override
    protected final void deallocate() {
        releasePayload();
    }

    /**
     * Releases the buffer owned by the message, if there is one. The reference count
     * already reached zero, the message must not be used again afterwards.
     */
    protected void releasePayload() {
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + '{' + header + '}';
    }
}
