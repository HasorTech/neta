/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.codec.BadFrameException;

/**
 * {@link BadFrameException} raised when an MQTT packet cannot be encoded or decoded.
 * <p>
 * The packet that caused the exception stays where it was: bytes that fail to decode
 * remain in the receive queue, and a message that fails to encode is dropped from the
 * send queue. A protocol error leaves the connection in an undefined state, the
 * application is expected to close the channel once it has reported the failure.
 * <p>
 * {@link #getReasonCode()} carries the MQTT 5.0 reason code of the failure, for
 * example {@link MqttReasonCode#MALFORMED_PACKET} or {@link MqttReasonCode#PACKET_TOO_LARGE}.
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttReasonCode
 */
public class MqttException extends BadFrameException {
    private final MqttReasonCode reasonCode;

    /**
     * Creates a new instance.
     * @param reasonCode reason code of the failure
     * @param message detail message
     */
    public MqttException(MqttReasonCode reasonCode, String message) {
        super(message);
        this.reasonCode = reasonCode;
    }

    /**
     * Creates a new instance.
     * @param reasonCode reason code of the failure
     * @param message detail message
     * @param cause the failure that caused this exception
     */
    public MqttException(MqttReasonCode reasonCode, String message, Throwable cause) {
        super(message, cause);
        this.reasonCode = reasonCode;
    }

    /**
     * Returns the MQTT 5.0 reason code of the failure.
     * @return the reason code
     */
    public MqttReasonCode getReasonCode() {
        return reasonCode;
    }

    /**
     * Creates a Malformed Packet (0x81) exception.
     * @param message detail message
     * @return the exception
     */
    public static MqttException malformed(String message) {
        return new MqttException(MqttReasonCode.MALFORMED_PACKET, message);
    }

    /**
     * Creates a Packet Too Large (0x95) exception.
     * @param message detail message
     * @return the exception
     */
    public static MqttException packetTooLarge(String message) {
        return new MqttException(MqttReasonCode.PACKET_TOO_LARGE, message);
    }
}
