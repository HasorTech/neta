/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Objects;

/**
 * Encoding and decoding utilities for QUIC variable-length integers.
 * <p>The implementation follows RFC 9000 Section 16 and handles the 1, 2, 4, and 8 byte variable-length integer format widely used by QUIC frames and transport parameters.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class QuicVarInt {
    private QuicVarInt() {
    }

    static final class Truncated extends IllegalArgumentException {
        Truncated(String message) {
            super(message);
        }
    }

    /**
     * Decodes one QUIC variable-length integer starting at the specified offset.
     * @param data raw byte array
     * @param offset starting decode offset
     * @return a length-2 array containing the decoded value and the number of bytes consumed
     */
    public static long[] decode(byte[] data, int offset) {
        if (offset < 0 || offset >= data.length) {
            throw new Truncated("Not enough data for varint at offset " + offset);
        }

        int prefix = (data[offset] & 0xFF) >>> 6;
        int length = 1 << prefix;
        if (length > data.length - offset) {
            throw new Truncated("Not enough data for " + length + "-byte varint at offset " + offset);
        }

        long value = data[offset] & (0x3F);
        for (int i = 1; i < length; i++) {
            value = (value << 8) | (data[offset + i] & 0xFF);
        }

        return new long[] { value, length };
    }

    /**
     * Encodes a QUIC variable-length integer into the target array at the specified offset.
     * @param dst target array
     * @param dstOffset starting write offset
     * @param value value to encode
     * @return the number of bytes written, which can only be 1, 2, 4, or 8
     */
    public static int encodeTo(byte[] dst, int dstOffset, long value) {
        return write(dst, dstOffset, value, encodedLength(value));
    }

    /** A packet Length field can use a wider encoding under RFC 9000 §16. */
    static int encodeTo(byte[] dst, int offset, long value, int width) {
        int minimum = encodedLength(value);
        if (width < minimum || (width != 1 && width != 2 && width != 4 && width != 8)) {
            throw new IllegalArgumentException("Invalid varint width: " + width);
        }
        return write(dst, offset, value, width);
    }

    private static int write(byte[] dst, int offset, long value, int width) {
        Objects.checkFromIndexSize(offset, width, dst.length);
        for (int i = width - 1; i >= 0; i--) {
            dst[offset + i] = (byte) value;
            value >>>= 8;
        }
        dst[offset] |= (byte) (Integer.numberOfTrailingZeros(width) << 6);
        return width;
    }

    /**
     * Encodes a QUIC variable-length integer and returns a newly allocated byte array.
     */
    public static byte[] encode(long value) {
        int width = encodedLength(value);
        byte[] result = new byte[width];
        write(result, 0, value, width);
        return result;
    }

    /**
     * Returns the number of bytes required to encode the specified value.
     * @return the result can only be 1, 2, 4, or 8
     */
    public static int encodedLength(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("Negative varint value: " + value);
        }
        if (value <= 63) {
            return 1;
        }
        if (value <= 16383) {
            return 2;
        }
        if (value <= 1073741823L) {
            return 4;
        }
        if (value <= 4611686018427387903L) {
            return 8;
        }

        throw new IllegalArgumentException("Value too large for varint encoding: " + value);
    }
}
