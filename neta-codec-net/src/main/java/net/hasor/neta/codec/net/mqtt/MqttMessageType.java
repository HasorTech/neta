/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;

/**
 * MQTT control packet types carried in the high nibble of the first header byte.
 * <p>
 * The low nibble holds the fixed header flags. Every type except PUBLISH has one
 * fixed flag value; the flags of a PUBLISH packet are DUP, QoS and RETAIN.
 * @author 赵永春 (zyc@hasor.net)
 */
public enum MqttMessageType {
    /** Client requests a connection to a server. */
    CONNECT(1, 0x00),
    /** Server acknowledges a connection request. */
    CONNACK(2, 0x00),
    /** Publish an application message. */
    PUBLISH(3, 0x00),
    /** Acknowledge a QoS 1 message. */
    PUBACK(4, 0x00),
    /** Assured delivery part 1. */
    PUBREC(5, 0x00),
    /** Assured delivery part 2. */
    PUBREL(6, 0x02),
    /** Assured delivery part 3. */
    PUBCOMP(7, 0x00),
    /** Client subscribes to topics. */
    SUBSCRIBE(8, 0x02),
    /** Server acknowledges a subscription. */
    SUBACK(9, 0x00),
    /** Client unsubscribes from topics. */
    UNSUBSCRIBE(10, 0x02),
    /** Server acknowledges an unsubscribe. */
    UNSUBACK(11, 0x00),
    /** Client keep-alive request. */
    PINGREQ(12, 0x00),
    /** Server keep-alive response. */
    PINGRESP(13, 0x00),
    /** The peer is disconnecting. */
    DISCONNECT(14, 0x00),
    /** Authentication exchange, MQTT 5.0 only. */
    AUTH(15, 0x00);

    private static final MqttMessageType[] TYPES = values();

    private final int code;
    private final int flags;

    MqttMessageType(int code, int flags) {
        this.code = code;
        this.flags = flags;
    }

    /**
     * Returns the packet type code.
     * @return the packet type code
     */
    public int getCode() {
        return code;
    }

    /**
     * Returns the fixed header flags the packet type uses.
     * @return the fixed header flags
     */
    public int getFlags() {
        return flags;
    }

    /**
     * Resolves a packet type code.
     * @param code packet type code
     * @return the matching packet type, or {@code null} when the code is reserved
     */
    public static MqttMessageType of(int code) {
        return code >= 1 && code <= TYPES.length ? TYPES[code - 1] : null;
    }

    /**
     * Returns whether the fixed header flags are valid for this packet type.
     * <p>
     * Reserved flags must be zero, and the QoS of a PUBLISH packet must not be 3.
     * @param flags low nibble of the first header byte
     * @return {@code true} when the flags can be used with this packet type
     */
    public boolean isValidFlags(int flags) {
        if (this == PUBLISH) {
            return (flags & 0x06) != 0x06;
        }
        return flags == this.flags;
    }

    /**
     * Returns whether this packet type exists in the given protocol version.
     * @param version protocol version of the connection
     * @return {@code false} only for AUTH before MQTT 5.0
     */
    public boolean isAllowedIn(MqttVersion version) {
        return this != AUTH || version.hasProperties();
    }
}
