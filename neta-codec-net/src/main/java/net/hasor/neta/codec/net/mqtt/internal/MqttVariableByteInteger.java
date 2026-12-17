/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.internal;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.net.mqtt.MqttException;

/**
 * Reads and writes the MQTT Variable Byte Integer (specification 1.5.5).
 * <p>
 * Each byte carries seven bits of the value, the least significant group first.
 * The high bit of a byte is set when another byte follows. At most four bytes
 * are allowed, so the largest value is {@link #MAX_VALUE}.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttVariableByteInteger {
    /** Largest number of bytes a Variable Byte Integer may use. */
    public static final int MAX_BYTES = 4;
    /** Largest value a Variable Byte Integer can carry. */
    public static final int MAX_VALUE = 268435455;

    private MqttVariableByteInteger() {
    }

    /**
     * Returns the number of bytes of the shortest encoding of the value.
     * @param value value to encode
     * @return the number of bytes, or {@code 0} when the value cannot be encoded
     */
    public static int encodedSize(int value) {
        if (value < 0 || value > MAX_VALUE) {
            return 0;
        }
        if (value < 128) {
            return 1;
        }
        if (value < 16384) {
            return 2;
        }
        if (value < 2097152) {
            return 3;
        }
        return 4;
    }

    /**
     * Writes the shortest encoding of the value.
     * @param out target buffer
     * @param value value to encode
     * @throws MqttException PACKET_TOO_LARGE when the value cannot be encoded
     */
    public static void write(ByteBuf out, int value) {
        if (value < 0 || value > MAX_VALUE) {
            throw MqttException.packetTooLarge("variable byte integer out of range: " + value);
        }

        do {
            int encoded = value % 128;
            value /= 128;
            if (value > 0) {
                encoded |= 0x80;
            }
            out.writeByte((byte) encoded);
        } while (value > 0);
    }

    /**
     * Reads a Variable Byte Integer from the bytes before {@code limit}.
     * @param in source buffer
     * @param offset offset of the first byte, relative to the reader index
     * @param limit offset past which no byte may be read, relative to the reader index
     * @return the decoded value, or {@code null} when the integer is not complete before {@code limit}
     * @throws MqttException MALFORMED_PACKET when the integer needs more than four bytes
     */
    public static Decoded read(ByteBuf in, int offset, int limit) {
        int value = 0;
        int multiplier = 1;
        int size = 0;
        int digit;

        do {
            if (size == MAX_BYTES) {
                throw MqttException.malformed("variable byte integer exceeds " + MAX_BYTES + " bytes");
            }
            if (offset + size >= limit) {
                return null;
            }

            digit = in.getUInt8(offset + size);
            value += (digit & 0x7F) * multiplier;
            multiplier *= 128;
            size++;
        } while ((digit & 0x80) != 0);

        return new Decoded(value, size);
    }

    /** A decoded Variable Byte Integer together with the number of bytes it used. */
    public static final class Decoded {
        private final int value;
        private final int size;

        private Decoded(int value, int size) {
            this.value = value;
            this.size = size;
        }

        /**
         * Returns the decoded value.
         * @return the decoded value
         */
        public int getValue() {
            return value;
        }

        /**
         * Returns the number of bytes the integer used.
         * @return the number of bytes
         */
        public int getSize() {
            return size;
        }

        /**
         * Returns whether the integer used its shortest encoding. MQTT 5.0 requires the
         * shortest encoding, earlier versions tolerate longer ones.
         * @return whether the encoding is the shortest one
         */
        public boolean isMinimal() {
            return size == encodedSize(value);
        }
    }
}
