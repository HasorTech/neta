/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;

/**
 * Reason codes of MQTT 5.0.
 * <p>
 * MQTT 5.0 carries a reason code in CONNACK, PUBACK, PUBREC, PUBREL, PUBCOMP,
 * SUBACK, UNSUBACK, AUTH and DISCONNECT packets. MQTT 3.1 and 3.1.1 have no
 * reason codes, but a code of this table is still attached to every
 * {@link MqttException} raised by the codec, so the failure can be reported
 * to the peer with a packet of the matching version.
 * <p>
 * The meaning of a code depends on the packet that carries it. For example
 * {@code 0x00}, {@code 0x01} and {@code 0x02} are the granted QoS levels inside
 * a SUBACK packet, and {@code 0x80} is the subscription failure code there.
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttException
 */
public enum MqttReasonCode {
    /** Success, or a granted QoS 0 inside SUBACK. */
    SUCCESS(0x00),
    /** The peer is disconnecting as requested. */
    NORMAL_DISCONNECTION(0x00),
    GRANTED_QOS_0(0x00),
    GRANTED_QOS_1(0x01),
    GRANTED_QOS_2(0x02),
    /** The peer is disconnecting but wants its Will Message to be published. */
    DISCONNECT_WITH_WILL_MESSAGE(0x04),
    /** No subscriber matched the message, sent only by the server. */
    NO_MATCHING_SUBSCRIBERS(0x10),
    /** No subscription with the given topic filter existed. */
    NO_SUBSCRIPTION_EXISTED(0x11),
    /** Continue the authentication exchange. */
    CONTINUE_AUTHENTICATION(0x18),
    /** Re-authenticate now. */
    RE_AUTHENTICATE(0x19),
    /** An error not covered by a more specific code. */
    UNSPECIFIED_ERROR(0x80),
    /** The received packet could not be parsed according to the specification. */
    MALFORMED_PACKET(0x81),
    /** The packet was well-formed but unexpected or inconsistent. */
    PROTOCOL_ERROR(0x82),
    /** An error not covered by a more specific code, with a Reason String. */
    IMPLEMENTATION_SPECIFIC_ERROR(0x83),
    /** The server does not support the protocol version of the CONNECT packet. */
    UNSUPPORTED_PROTOCOL_VERSION(0x84),
    /** The Client Identifier is not accepted. */
    CLIENT_IDENTIFIER_NOT_VALID(0x85),
    /** The user name or password is wrong. */
    BAD_USER_NAME_OR_PASSWORD(0x86),
    /** The peer is not authorized. */
    NOT_AUTHORIZED(0x87),
    /** The server is not available, the peer should try again later. */
    SERVER_UNAVAILABLE(0x88),
    /** The server is busy, the peer should try again later. */
    SERVER_BUSY(0x89),
    /** The peer is banned. */
    BANNED(0x8A),
    /** The server is shutting down. */
    SERVER_SHUTTING_DOWN(0x8B),
    /** The authentication method is not supported. */
    BAD_AUTHENTICATION_METHOD(0x8C),
    /** The connection timed out because no packet was received. */
    KEEP_ALIVE_TIMEOUT(0x8D),
    /** Another connection took over the session. */
    SESSION_TAKEN_OVER(0x8E),
    /** The Topic Filter is not accepted. */
    TOPIC_FILTER_INVALID(0x8F),
    /** The Topic Name is not accepted. */
    TOPIC_NAME_INVALID(0x90),
    /** The Packet Identifier is already in use. */
    PACKET_IDENTIFIER_IN_USE(0x91),
    /** The Packet Identifier is not valid. */
    PACKET_IDENTIFIER_NOT_FOUND(0x92),
    /** More QoS 1 and QoS 2 packets arrived than the Receive Maximum allows. */
    RECEIVE_MAXIMUM_EXCEEDED(0x93),
    /** The Topic Alias is not valid. */
    TOPIC_ALIAS_INVALID(0x94),
    /** The packet is larger than the Maximum Packet Size. */
    PACKET_TOO_LARGE(0x95),
    /** Packets arrived faster than the limit allows. */
    MESSAGE_RATE_TOO_HIGH(0x96),
    /** The publish quota was exceeded. */
    QUOTA_EXCEEDED(0x97),
    /** The disconnect is caused by an administrative action. */
    ADMINISTRATIVE_ACTION(0x98),
    /** The payload does not match the Payload Format Indicator. */
    PAYLOAD_FORMAT_INVALID(0x99),
    /** The server does not support retained messages. */
    RETAIN_NOT_SUPPORTED(0x9A),
    /** The server does not support the QoS level. */
    QOS_NOT_SUPPORTED(0x9B),
    /** The peer should connect to another server. */
    USE_ANOTHER_SERVER(0x9C),
    /** The server moved, the peer should connect to the new address. */
    SERVER_MOVED(0x9D),
    /** The server does not support shared subscriptions. */
    SHARED_SUBSCRIPTIONS_NOT_SUPPORTED(0x9E),
    /** Too many connections were made in a short time. */
    CONNECTION_RATE_EXCEEDED(0x9F),
    /** The connection exceeded the maximum connect time. */
    MAXIMUM_CONNECT_TIME(0xA0),
    /** The server does not support Subscription Identifiers. */
    SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED(0xA1),
    /** The server does not support wildcard subscriptions. */
    WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED(0xA2);

    private static final MqttReasonCode[] CODES = new MqttReasonCode[256];

    static {
        // 0x00 also means normal disconnect or granted QoS 0. Resolve these with of(type, code).
        for (MqttReasonCode reason : values()) {
            if (CODES[reason.code] == null) {
                CODES[reason.code] = reason;
            }
        }
    }

    private final int code;

    MqttReasonCode(int code) {
        this.code = code;
    }

    /**
     * Returns the reason code value.
     * @return the reason code value
     */
    public int getCode() {
        return code;
    }

    /**
     * Resolves a reason code value.
     * @param code reason code value
     * @return the matching reason code, or {@code null} when the value is not defined
     */
    public static MqttReasonCode of(int code) {
        return code >= 0 && code < CODES.length ? CODES[code] : null;
    }

    /** Resolve a value in the packet-specific tables in MQTT 5 sections 3.2 through 3.15. */
    public static MqttReasonCode of(MqttMessageType type, int code) {
        if (code == 0 && type == MqttMessageType.DISCONNECT) {
            return NORMAL_DISCONNECTION;
        }
        if (code == 0 && type == MqttMessageType.SUBACK) {
            return GRANTED_QOS_0;
        }

        boolean allowed = switch (type) {
            case CONNACK -> code == 0 || (code >= 0x80 && code <= 0x8A) || code == 0x8C || code == 0x90 || code == 0x95 || code == 0x97 || (code >= 0x99 && code <= 0x9D) || code == 0x9F;
            case PUBACK, PUBREC -> code == 0 || code == 0x10 || code == 0x80 || code == 0x83 || code == 0x87 || code == 0x90 || code == 0x91 || code == 0x97 || code == 0x99;
            case PUBREL, PUBCOMP -> code == 0 || code == 0x92;
            case SUBACK -> (code >= 0 && code <= 2) || code == 0x80 || code == 0x83 || code == 0x87 || code == 0x8F || code == 0x91 || code == 0x97 || code == 0x9E || code == 0xA1 || code == 0xA2;
            case UNSUBACK -> code == 0 || code == 0x11 || code == 0x80 || code == 0x83 || code == 0x87 || code == 0x8F || code == 0x91;
            case DISCONNECT -> code == 4 || (code >= 0x80 && code <= 0x83) || code == 0x87 || code == 0x89 || code == 0x8B || (code >= 0x8D && code <= 0x90) || (code >= 0x93 && code <= 0xA2);
            case AUTH -> code == 0 || code == 0x18 || code == 0x19;
            default -> false;
        };
        if (!allowed) {
            throw MqttException.malformed("invalid " + type + " reason code 0x" + Integer.toHexString(code));
        }
        return of(code);
    }
}
