/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.frames;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class Http3VariableIntegerTest extends Http3CodecTestSupport {
    @Test
    public void testQuicVarIntSmallValues() {
        // 1-byte encoding: 0-63
        for (int i = 0; i <= 63; i++) {
            byte[] encoded = QuicVarInt.encode(i);
            assertEquals(1, encoded.length);
            long[] decoded = QuicVarInt.decode(encoded, 0);
            assertEquals(i, decoded[0]);
            assertEquals(1L, decoded[1]);
        }
    }

    @Test
    public void testQuicVarInt2Byte() {
        // 2-byte encoding: 64-16383
        long[] testValues = { 64, 100, 1000, 16383 };
        for (long v : testValues) {
            byte[] encoded = QuicVarInt.encode(v);
            assertEquals(2, encoded.length);
            long[] decoded = QuicVarInt.decode(encoded, 0);
            assertEquals(v, decoded[0]);
            assertEquals(2L, decoded[1]);
        }
    }

    @Test
    public void testQuicVarInt4Byte() {
        // 4-byte encoding: 16384-1073741823
        long[] testValues = { 16384, 100000, 1073741823L };
        for (long v : testValues) {
            byte[] encoded = QuicVarInt.encode(v);
            assertEquals(4, encoded.length);
            long[] decoded = QuicVarInt.decode(encoded, 0);
            assertEquals(v, decoded[0]);
            assertEquals(4L, decoded[1]);
        }
    }

    @Test
    public void testQuicVarIntEncodedLength() {
        assertEquals(1, QuicVarInt.encodedLength(0));
        assertEquals(1, QuicVarInt.encodedLength(63));
        assertEquals(2, QuicVarInt.encodedLength(64));
        assertEquals(2, QuicVarInt.encodedLength(16383));
        assertEquals(4, QuicVarInt.encodedLength(16384));
        assertEquals(4, QuicVarInt.encodedLength(1073741823L));
        assertEquals(8, QuicVarInt.encodedLength(1073741824L));
    }

    @Test
    public void testQuicVarIntEncodeTo() {
        byte[] dst = new byte[16];
        int len = QuicVarInt.encodeTo(dst, 0, 42);
        assertEquals(1, len);
        long[] decoded = QuicVarInt.decode(dst, 0);
        assertEquals(42L, decoded[0]);

        len = QuicVarInt.encodeTo(dst, 0, 500);
        assertEquals(2, len);
        decoded = QuicVarInt.decode(dst, 0);
        assertEquals(500L, decoded[0]);
    }
}
