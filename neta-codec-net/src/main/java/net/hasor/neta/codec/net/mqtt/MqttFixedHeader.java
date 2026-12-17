/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.util.Objects;
import net.hasor.neta.codec.net.mqtt.message.MqttMessage;

/**
 * Fixed header of an MQTT control packet.
 * <p>
 * It holds the packet type, the fixed header flags and the Remaining Length.
 * DUP, QoS and RETAIN exist only on a PUBLISH packet; for every other packet
 * type they are {@code false}, {@link MqttQoS#AT_MOST_ONCE} and {@code false}.
 * <p>
 * When a packet is encoded the Remaining Length is computed from the message,
 * the stored value is the one read while decoding.
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttMessage
 */
public record MqttFixedHeader(MqttMessageType messageType, boolean dup, MqttQoS qos, boolean retain, int remainingLength) {
    public MqttFixedHeader(MqttMessageType messageType, boolean dup, MqttQoS qos, boolean retain, int remainingLength) {
        this.messageType = Objects.requireNonNull(messageType, "messageType");
        this.qos = Objects.requireNonNull(qos, "qos");
        if (messageType != MqttMessageType.PUBLISH && (dup || retain || qos != MqttQoS.AT_MOST_ONCE)) {
            throw new IllegalArgumentException("DUP, QoS and RETAIN are only defined for PUBLISH.");
        }
        if (remainingLength < 0 || remainingLength > 268435455) {
            throw new IllegalArgumentException("remainingLength: " + remainingLength);
        }
        this.dup = dup;
        this.retain = retain;
        this.remainingLength = remainingLength;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof MqttFixedHeader other)) {
            return false;
        }

        return messageType == other.messageType && dup == other.dup && qos == other.qos && retain == other.retain && remainingLength == other.remainingLength;
    }

    @Override
    public int hashCode() {
        return 31 * (31 * (31 * (31 * messageType.hashCode() + Boolean.hashCode(dup)) + qos.hashCode()) + Boolean.hashCode(retain)) + remainingLength;
    }

    @Override
    public String toString() {
        return "MqttFixedHeader{type=" + messageType + ", dup=" + dup + ", qos=" + qos + ", retain=" + retain + ", remainingLength=" + remainingLength + '}';
    }
}
