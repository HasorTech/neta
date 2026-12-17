/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;

/** PUBACK, PUBREC, PUBREL and PUBCOMP share the same variable header. */
public abstract class AbstractMqttPublishReply extends AbstractMqttReasonMessage {
    private int packetId = -1;

    protected AbstractMqttPublishReply(MqttMessageType type) {
        super(type);
    }

    public int getPacketId() {
        return this.packetId;
    }

    public void setPacketId(int packetId) {
        this.packetId = packetId;
    }

    @Override
    public String toString() {
        return getMessageType() + "{packetId=" + this.packetId + ", reasonCode=" + getReasonCode() + "}";
    }
}
