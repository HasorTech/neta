/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import java.util.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.net.mqtt.MqttException;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.internal.MqttPacketReader;
import net.hasor.neta.codec.net.mqtt.internal.MqttPacketRules;
import net.hasor.neta.codec.net.mqtt.internal.MqttUtf8;
import net.hasor.neta.codec.net.mqtt.internal.MqttVariableByteInteger;

/**
 * Properties of an MQTT 5.0 packet (specification 2.2.2).
 * <p>
 * A property is an identifier followed by a value of a fixed data type. Each
 * identifier is permitted in defined packet types only, and most identifiers may
 * appear at most once; {@link #USER_PROPERTY} and PUBLISH subscription identifiers may repeat. Reading a property that
 * is not permitted for the packet, or a second copy of a single-valued property,
 * fails with a Malformed Packet error.
 * <p>
 * Values are stored as {@link Integer}, {@link String}, {@code byte[]} or
 * {@code String[]}, depending on the data type of the identifier.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttProperties {
    /** Payload Format Indicator (Byte). */
    public static final int PAYLOAD_FORMAT_INDICATOR          = 0x01;
    /** Message Expiry Interval (Four Byte Integer). */
    public static final int MESSAGE_EXPIRY_INTERVAL           = 0x02;
    /** Content Type (UTF-8 Encoded String). */
    public static final int CONTENT_TYPE                      = 0x03;
    /** Response Topic (UTF-8 Encoded String). */
    public static final int RESPONSE_TOPIC                    = 0x08;
    /** Correlation Data (Binary Data). */
    public static final int CORRELATION_DATA                  = 0x09;
    /** Subscription Identifier (Variable Byte Integer). */
    public static final int SUBSCRIPTION_IDENTIFIER           = 0x0B;
    /** Session Expiry Interval (Four Byte Integer). */
    public static final int SESSION_EXPIRY_INTERVAL           = 0x11;
    /** Assigned Client Identifier (UTF-8 Encoded String). */
    public static final int ASSIGNED_CLIENT_IDENTIFIER        = 0x12;
    /** Server Keep Alive (Two Byte Integer). */
    public static final int SERVER_KEEP_ALIVE                 = 0x13;
    /** Authentication Method (UTF-8 Encoded String). */
    public static final int AUTHENTICATION_METHOD             = 0x15;
    /** Authentication Data (Binary Data). */
    public static final int AUTHENTICATION_DATA               = 0x16;
    /** Request Problem Information (Byte). */
    public static final int REQUEST_PROBLEM_INFORMATION       = 0x17;
    /** Will Delay Interval (Four Byte Integer). */
    public static final int WILL_DELAY_INTERVAL               = 0x18;
    /** Request Response Information (Byte). */
    public static final int REQUEST_RESPONSE_INFORMATION      = 0x19;
    /** Response Information (UTF-8 Encoded String). */
    public static final int RESPONSE_INFORMATION              = 0x1A;
    /** Server Reference (UTF-8 Encoded String). */
    public static final int SERVER_REFERENCE                  = 0x1C;
    /** Reason String (UTF-8 Encoded String). */
    public static final int REASON_STRING                     = 0x1F;
    /** Receive Maximum (Two Byte Integer). */
    public static final int RECEIVE_MAXIMUM                   = 0x21;
    /** Topic Alias Maximum (Two Byte Integer). */
    public static final int TOPIC_ALIAS_MAXIMUM               = 0x22;
    /** Topic Alias (Two Byte Integer). */
    public static final int TOPIC_ALIAS                       = 0x23;
    /** Maximum QoS (Byte). */
    public static final int MAXIMUM_QOS                       = 0x24;
    /** Retain Available (Byte). */
    public static final int RETAIN_AVAILABLE                  = 0x25;
    /** User Property (UTF-8 String Pair). */
    public static final int USER_PROPERTY                     = 0x26;
    /** Maximum Packet Size (Four Byte Integer). */
    public static final int MAXIMUM_PACKET_SIZE               = 0x27;
    /** Wildcard Subscription Available (Byte). */
    public static final int WILDCARD_SUBSCRIPTION_AVAILABLE   = 0x28;
    /** Subscription Identifier Available (Byte). */
    public static final int SUBSCRIPTION_IDENTIFIER_AVAILABLE = 0x29;
    /** Shared Subscription Available (Byte). */
    public static final int SHARED_SUBSCRIPTION_AVAILABLE     = 0x2A;

    private enum ValueType {
        BYTE,
        TWO_BYTE,
        FOUR_BYTE,
        VARIABLE_BYTE,
        UTF8,
        BINARY,
        STRING_PAIR
    }

    private static final Map<MqttMessageType, Set<Integer>> PERMITTED;

    static {
        Map<MqttMessageType, Set<Integer>> permitted = new EnumMap<>(MqttMessageType.class);
        permitted.put(MqttMessageType.CONNECT, Set.of(SESSION_EXPIRY_INTERVAL, RECEIVE_MAXIMUM, MAXIMUM_PACKET_SIZE, TOPIC_ALIAS_MAXIMUM,//
                REQUEST_RESPONSE_INFORMATION, REQUEST_PROBLEM_INFORMATION, USER_PROPERTY, AUTHENTICATION_METHOD, AUTHENTICATION_DATA));
        permitted.put(MqttMessageType.CONNACK, Set.of(SESSION_EXPIRY_INTERVAL, RECEIVE_MAXIMUM, MAXIMUM_PACKET_SIZE, TOPIC_ALIAS_MAXIMUM,//
                MAXIMUM_QOS, RETAIN_AVAILABLE, WILDCARD_SUBSCRIPTION_AVAILABLE, SUBSCRIPTION_IDENTIFIER_AVAILABLE, SHARED_SUBSCRIPTION_AVAILABLE,//
                ASSIGNED_CLIENT_IDENTIFIER, SERVER_KEEP_ALIVE, RESPONSE_INFORMATION, SERVER_REFERENCE, REASON_STRING, AUTHENTICATION_METHOD, AUTHENTICATION_DATA, USER_PROPERTY));
        permitted.put(MqttMessageType.PUBLISH, Set.of(PAYLOAD_FORMAT_INDICATOR, MESSAGE_EXPIRY_INTERVAL, TOPIC_ALIAS, RESPONSE_TOPIC,//
                CORRELATION_DATA, USER_PROPERTY, SUBSCRIPTION_IDENTIFIER, CONTENT_TYPE));
        Set<Integer> pubAck = Set.of(REASON_STRING, USER_PROPERTY);
        permitted.put(MqttMessageType.PUBACK, pubAck);
        permitted.put(MqttMessageType.PUBREC, pubAck);
        permitted.put(MqttMessageType.PUBREL, pubAck);
        permitted.put(MqttMessageType.PUBCOMP, pubAck);
        permitted.put(MqttMessageType.SUBSCRIBE, Set.of(SUBSCRIPTION_IDENTIFIER, USER_PROPERTY));
        permitted.put(MqttMessageType.SUBACK, pubAck);
        permitted.put(MqttMessageType.UNSUBSCRIBE, Set.of(USER_PROPERTY));
        permitted.put(MqttMessageType.UNSUBACK, pubAck);
        permitted.put(MqttMessageType.DISCONNECT, Set.of(SESSION_EXPIRY_INTERVAL, REASON_STRING, USER_PROPERTY, SERVER_REFERENCE));
        permitted.put(MqttMessageType.AUTH, Set.of(AUTHENTICATION_METHOD, AUTHENTICATION_DATA, REASON_STRING, USER_PROPERTY));
        PERMITTED = permitted;
    }

    private final LinkedHashMap<Integer, Object> values          = new LinkedHashMap<>();
    private final List<Integer>                  subscriptionIds = new ArrayList<>();
    private final ArrayList<String[]>            userProperties  = new ArrayList<>();

    /**
     * Returns whether no property is stored.
     * @return {@code true} when there is no property
     */
    public boolean isEmpty() {
        return this.values.isEmpty() && this.subscriptionIds.isEmpty() && this.userProperties.isEmpty();
    }

    /**
     * Returns whether a property with the identifier is stored.
     * @param id property identifier
     * @return whether the property is stored
     */
    public boolean contains(int id) {
        if (id == SUBSCRIPTION_IDENTIFIER) {
            return !this.subscriptionIds.isEmpty();
        }
        return id == USER_PROPERTY ? !this.userProperties.isEmpty() : this.values.containsKey(id);
    }

    /**
     * Returns the numeric value of a property.
     * @param id property identifier of a Byte, Two Byte, Four Byte or Variable Byte Integer property
     * @return the value, or {@code null} when the property is absent
     */
    public Integer getInteger(int id) {
        if (id == SUBSCRIPTION_IDENTIFIER) {
            return this.subscriptionIds.isEmpty() ? null : this.subscriptionIds.get(0);
        }
        Object value = this.values.get(id);
        return value instanceof Integer ? (Integer) value : null;
    }

    /**
     * Returns the text value of a property.
     * @param id property identifier of a UTF-8 Encoded String property
     * @return the value, or {@code null} when the property is absent
     */
    public String getString(int id) {
        Object value = this.values.get(id);
        return value instanceof String ? (String) value : null;
    }

    /**
     * Returns the binary value of a property.
     * @param id property identifier of a Binary Data property
     * @return the value, or {@code null} when the property is absent
     */
    public byte[] getBinary(int id) {
        Object value = this.values.get(id);
        return value instanceof byte[] ? (byte[]) value : null;
    }

    /**
     * Returns the user properties of the packet.
     * @return the user properties, each entry as {@code [key, value]}
     */
    public List<String[]> getUserProperties() {
        return this.userProperties;
    }

    /**
     * Sets a numeric property.
     * @param id property identifier of a Byte, Two Byte, Four Byte or Variable Byte Integer property
     * @param value the value
     */
    public void setInteger(int id, int value) {
        if (id == SUBSCRIPTION_IDENTIFIER) {
            this.subscriptionIds.clear();
            addSubscriptionIdentifier(value);
            return;
        }
        checkType(id, ValueType.BYTE, ValueType.TWO_BYTE, ValueType.FOUR_BYTE, ValueType.VARIABLE_BYTE);
        this.values.put(id, value);
    }

    /** All matching subscription identifiers, including duplicates, in wire order. */
    public List<Integer> getSubscriptionIdentifiers() {
        return Collections.unmodifiableList(this.subscriptionIds);
    }

    public void addSubscriptionIdentifier(int value) {
        if (value <= 0 || value > MqttVariableByteInteger.MAX_VALUE) {
            throw MqttException.malformed("subscription identifier out of range");
        }
        this.subscriptionIds.add(value);
    }

    /** Four-byte properties are unsigned on the wire. */
    public Long getUnsignedInt(int id) {
        checkType(id, ValueType.FOUR_BYTE);
        Integer value = getInteger(id);
        return value == null ? null : Integer.toUnsignedLong(value);
    }

    public void setUnsignedInt(int id, long value) {
        checkType(id, ValueType.FOUR_BYTE);
        if (value < 0 || value > 0xFFFFFFFFL) {
            throw new IllegalArgumentException("unsigned property out of range");
        }
        this.values.put(id, (int) value);
    }

    /**
     * Sets a text property.
     * @param id property identifier of a UTF-8 Encoded String property
     * @param value the value
     */
    public void setString(int id, String value) {
        checkType(id, ValueType.UTF8);
        this.values.put(id, value);
    }

    /**
     * Sets a binary property.
     * @param id property identifier of a Binary Data property
     * @param value the value
     */
    public void setBinary(int id, byte[] value) {
        checkType(id, ValueType.BINARY);
        this.values.put(id, value);
    }

    /**
     * Adds a user property.
     * @param key the property key
     * @param value the property value
     */
    public void addUserProperty(String key, String value) {
        this.userProperties.add(new String[] { key, value });
    }

    /**
     * Removes a property.
     * @param id property identifier
     */
    public void remove(int id) {
        if (id == SUBSCRIPTION_IDENTIFIER) {
            this.subscriptionIds.clear();
        } else if (id == USER_PROPERTY) {
            this.userProperties.clear();
        } else {
            this.values.remove(id);
        }
    }

    private void checkType(int id, ValueType... allowed) {
        if (Arrays.asList(allowed).contains(typeOf(id))) {
            return;
        }
        throw new IllegalArgumentException("property 0x" + Integer.toHexString(id) + " is not of the requested data type.");
    }

    /**
     * Reads the properties of one packet. The packet always carries a Property
     * Length, even when it is zero.
     * @param reader reader positioned at the Property Length
     * @param packet the packet type the properties belong to
     * @param will whether the properties belong to the Will of a CONNECT packet
     * @return the properties, possibly empty
     * @throws MqttException MALFORMED_PACKET on an unknown identifier, a duplicated
     *         single-valued property or a length that exceeds the packet
     */
    public static MqttProperties readFrom(MqttPacketReader reader, MqttMessageType packet, boolean will) {
        MqttPacketReader section = reader.readSection();
        MqttProperties properties = new MqttProperties();
        while (section.remaining() > 0) {
            int id = section.readVariableInteger();
            ValueType type = typeOf(id);
            if (type == null || !isPermitted(packet, id, will)) {
                throw MqttException.malformed("property 0x" + Integer.toHexString(id) + " not allowed in " + packet);
            }
            boolean multiple = id == USER_PROPERTY || (id == SUBSCRIPTION_IDENTIFIER && packet == MqttMessageType.PUBLISH);
            if (!multiple && properties.contains(id)) {
                throw MqttException.malformed("property 0x" + Integer.toHexString(id) + " appears more than once");
            }

            switch (type) {
                case BYTE -> properties.values.put(id, section.readUInt8());
                case TWO_BYTE -> properties.values.put(id, section.readUInt16());
                case FOUR_BYTE -> properties.values.put(id, (int) section.readUInt32());
                case VARIABLE_BYTE -> properties.addSubscriptionIdentifier(section.readVariableInteger());
                case UTF8 -> properties.values.put(id, section.readUtf8());
                case BINARY -> properties.values.put(id, section.readBytes(section.readUInt16()));
                case STRING_PAIR -> properties.addUserProperty(section.readUtf8(), section.readUtf8());
            }
        }
        return properties;
    }

    /** Packet-specific property restrictions in MQTT 5 section 3, for both wire directions. */
    public void validateFor(MqttMessageType packet, boolean will) {
        if (!this.subscriptionIds.isEmpty() && (will || (packet != MqttMessageType.PUBLISH && (packet != MqttMessageType.SUBSCRIBE || this.subscriptionIds.size() != 1)))) {
            throw MqttException.malformed("invalid subscription identifiers in " + packet);
        }
        if (contains(AUTHENTICATION_DATA) && !contains(AUTHENTICATION_METHOD)) {
            throw MqttException.malformed("authentication data requires an authentication method");
        }
        for (Map.Entry<Integer, Object> entry : this.values.entrySet()) {
            int id = entry.getKey();
            Object value = entry.getValue();
            if (!isPermitted(packet, id, will) || value == null) {
                throw MqttException.malformed("invalid property 0x" + Integer.toHexString(id) + " for " + packet);
            }
            if (value instanceof Integer number) {
                boolean invalid = switch (typeOf(id)) {
                    case BYTE -> number != 0 && number != 1;
                    case TWO_BYTE -> number < 0 || number > 65535 || (number == 0 && (id == RECEIVE_MAXIMUM || id == TOPIC_ALIAS));
                    case FOUR_BYTE -> id == MAXIMUM_PACKET_SIZE && number == 0;
                    default -> true;
                };
                if (invalid) {
                    throw MqttException.malformed("property 0x" + Integer.toHexString(id) + " out of range");
                }
            } else if (id == RESPONSE_TOPIC) {
                MqttPacketRules.checkTopic((String) value);
            } else if (value instanceof byte[] bytes && bytes.length > 65535) {
                throw MqttException.malformed("binary property exceeds 65535 bytes");
            }
        }
    }

    /**
     * Returns the number of bytes the properties occupy on the wire, including the
     * Property Length itself. An empty set occupies one byte.
     * @return the encoded size
     */
    public int encodedLength() {
        int dataLength = computeLength();
        return MqttVariableByteInteger.encodedSize(dataLength) + dataLength;
    }

    private int computeLength() {
        int length = 0;
        for (Map.Entry<Integer, Object> entry : this.values.entrySet()) {
            int id = entry.getKey();
            length += MqttVariableByteInteger.encodedSize(id);
            Object value = entry.getValue();
            if (value instanceof Integer integer) {
                length += valueSize(id);
            } else if (value instanceof String string) {
                length += 2 + MqttUtf8.encodedLength(string);
            } else if (value instanceof byte[] bytes) {
                length += 2 + bytes.length;
            }
        }
        for (int id : this.subscriptionIds) {
            length += 1 + MqttVariableByteInteger.encodedSize(id);
        }
        for (String[] pair : this.userProperties) {
            length += MqttVariableByteInteger.encodedSize(USER_PROPERTY);
            length += 2 + MqttUtf8.encodedLength(pair[0]);
            length += 2 + MqttUtf8.encodedLength(pair[1]);
        }
        return length;
    }

    /**
     * Writes the properties with their Property Length. An empty set is written
     * as a Property Length of zero.
     * @param out target buffer
     */
    public void writeTo(ByteBuf out) {
        MqttVariableByteInteger.write(out, computeLength());
        for (Map.Entry<Integer, Object> entry : this.values.entrySet()) {
            int id = entry.getKey();
            MqttVariableByteInteger.write(out, id);
            Object value = entry.getValue();
            if (value instanceof Integer integer) {
                writeValue(out, id, integer);
            } else if (value instanceof String string) {
                writeUtf8(out, string);
            } else if (value instanceof byte[] bytes) {
                out.writeInt16((short) bytes.length);
                out.writeBytes(bytes, 0, bytes.length);
            }
        }
        for (int id : this.subscriptionIds) {
            MqttVariableByteInteger.write(out, SUBSCRIPTION_IDENTIFIER);
            MqttVariableByteInteger.write(out, id);
        }
        for (String[] pair : this.userProperties) {
            MqttVariableByteInteger.write(out, USER_PROPERTY);
            writeUtf8(out, pair[0]);
            writeUtf8(out, pair[1]);
        }
    }

    private static int valueSize(int id) {
        return switch (typeOf(id)) {
            case BYTE -> 1;
            case TWO_BYTE -> 2;
            case FOUR_BYTE -> 4;
            default -> 0;
        };
    }

    private static void writeValue(ByteBuf out, int id, int value) {
        switch (typeOf(id)) {
            case BYTE:
                out.writeByte((byte) value);
                break;
            case TWO_BYTE:
                out.writeInt16((short) value);
                break;
            case FOUR_BYTE:
                out.writeUInt32(Integer.toUnsignedLong(value));
                break;
            default:
                throw new IllegalArgumentException("property 0x" + Integer.toHexString(id) + " is not numeric.");
        }
    }

    private static void writeUtf8(ByteBuf out, String text) {
        int length = MqttUtf8.encodedLength(text);
        out.writeInt16((short) length);
        if (length > 0) {
            out.writeBytes(text.getBytes(java.nio.charset.StandardCharsets.UTF_8), 0, length);
        }
    }

    private static boolean isPermitted(MqttMessageType packet, int id, boolean will) {
        if (will) {
            return id == PAYLOAD_FORMAT_INDICATOR || id == MESSAGE_EXPIRY_INTERVAL || id == CONTENT_TYPE//
                    || id == RESPONSE_TOPIC || id == CORRELATION_DATA || id == USER_PROPERTY || id == WILL_DELAY_INTERVAL;
        }
        Set<Integer> permitted = PERMITTED.get(packet);
        return permitted != null && permitted.contains(id);
    }

    private static ValueType typeOf(int id) {
        return switch (id) {
            case PAYLOAD_FORMAT_INDICATOR, REQUEST_PROBLEM_INFORMATION, REQUEST_RESPONSE_INFORMATION,//
                 MAXIMUM_QOS, RETAIN_AVAILABLE, WILDCARD_SUBSCRIPTION_AVAILABLE, SUBSCRIPTION_IDENTIFIER_AVAILABLE,//
                 SHARED_SUBSCRIPTION_AVAILABLE -> ValueType.BYTE;
            case SERVER_KEEP_ALIVE, RECEIVE_MAXIMUM, TOPIC_ALIAS_MAXIMUM, TOPIC_ALIAS -> ValueType.TWO_BYTE;
            case MESSAGE_EXPIRY_INTERVAL, SESSION_EXPIRY_INTERVAL, WILL_DELAY_INTERVAL, MAXIMUM_PACKET_SIZE -> ValueType.FOUR_BYTE;
            case SUBSCRIPTION_IDENTIFIER -> ValueType.VARIABLE_BYTE;
            case CONTENT_TYPE, RESPONSE_TOPIC, ASSIGNED_CLIENT_IDENTIFIER, AUTHENTICATION_METHOD,//
                 RESPONSE_INFORMATION, SERVER_REFERENCE, REASON_STRING -> ValueType.UTF8;
            case CORRELATION_DATA, AUTHENTICATION_DATA -> ValueType.BINARY;
            case USER_PROPERTY -> ValueType.STRING_PAIR;
            default -> null;
        };
    }

    /**
     * Returns a concise summary for logs.
     * @return a summary of the stored properties
     */
    @Override
    public String toString() {
        if (isEmpty()) {
            return "MqttProperties{}";
        }
        return "MqttProperties" + (this.values.isEmpty() ? "" : this.values) + (this.subscriptionIds.isEmpty() ? "" : " subscriptions=" + this.subscriptionIds) + (this.userProperties.isEmpty() ? "" : " user=" + this.userProperties.size());
    }
}
