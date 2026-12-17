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
import net.hasor.neta.codec.net.mqtt.MqttReasonCode;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MqttVariableByteIntegerTest {
    @Test
    void encodedSizeMatchesSpec() {
        assertEquals(1, MqttVariableByteInteger.encodedSize(0));
        assertEquals(1, MqttVariableByteInteger.encodedSize(127));
        assertEquals(2, MqttVariableByteInteger.encodedSize(128));
        assertEquals(2, MqttVariableByteInteger.encodedSize(16383));
        assertEquals(3, MqttVariableByteInteger.encodedSize(16384));
        assertEquals(3, MqttVariableByteInteger.encodedSize(2097151));
        assertEquals(4, MqttVariableByteInteger.encodedSize(2097152));
        assertEquals(4, MqttVariableByteInteger.encodedSize(MqttVariableByteInteger.MAX_VALUE));
        assertEquals(0, MqttVariableByteInteger.encodedSize(-1));
        assertEquals(0, MqttVariableByteInteger.encodedSize(MqttVariableByteInteger.MAX_VALUE + 1));
    }

    @Test
    void writeUsesTheEncodingOfTheSpecification() {
        // Sample encodings from specification table 1-1.
        assertWrite(0, new byte[] { 0x00 });
        assertWrite(127, new byte[] { 0x7F });
        assertWrite(128, new byte[] { (byte) 0x80, 0x01 });
        assertWrite(16383, new byte[] { (byte) 0xFF, 0x7F });
        assertWrite(16384, new byte[] { (byte) 0x80, (byte) 0x80, 0x01 });
        assertWrite(2097151, new byte[] { (byte) 0xFF, (byte) 0xFF, 0x7F });
        assertWrite(2097152, new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01 });
        assertWrite(MqttVariableByteInteger.MAX_VALUE, new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F });
    }

    private static void assertWrite(int value, byte[] expected) {
        ByteBuf buffer = ByteBuf.wrap(new byte[MqttVariableByteInteger.MAX_BYTES], true);
        try {
            MqttVariableByteInteger.write(buffer, value);
            buffer.markWriter();
            byte[] written = new byte[expected.length];
            buffer.getBytes(0, written);
            assertArrayEquals(expected, written, "encoding of " + value);
        } finally {
            buffer.release();
        }
    }

    @Test
    void writeRejectsOutOfRangeValues() {
        ByteBuf buffer = ByteBuf.wrap(new byte[MqttVariableByteInteger.MAX_BYTES], true);
        try {
            assertThrows(MqttException.class, () -> MqttVariableByteInteger.write(buffer, -1));
            assertThrows(MqttException.class, () -> MqttVariableByteInteger.write(buffer, MqttVariableByteInteger.MAX_VALUE + 1));
        } finally {
            buffer.release();
        }
    }

    @Test
    void readReturnsNullWhenIncomplete() {
        ByteBuf buffer = ByteBuf.wrap(new byte[] { (byte) 0x80, 0x01 });
        try {
            // One byte before the limit: the continuation byte is missing.
            assertNull(MqttVariableByteInteger.read(buffer, 0, 1));
            assertEquals(128, MqttVariableByteInteger.read(buffer, 0, 2).getValue());
        } finally {
            buffer.release();
        }
    }

    @Test
    void readRejectsMoreThanFourBytes() {
        ByteBuf buffer = ByteBuf.wrap(new byte[] { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01 });
        try {
            MqttException e = assertThrows(MqttException.class, () -> MqttVariableByteInteger.read(buffer, 0, 5));
            assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());
        } finally {
            buffer.release();
        }
    }

    @Test
    void decodedKnowsItsSizeAndMinimality() {
        ByteBuf buffer = ByteBuf.wrap(new byte[] { (byte) 0x80, 0x01 });
        try {
            MqttVariableByteInteger.Decoded decoded = MqttVariableByteInteger.read(buffer, 0, 2);
            assertEquals(128, decoded.getValue());
            assertEquals(2, decoded.getSize());
            assertTrue(decoded.isMinimal());
        } finally {
            buffer.release();
        }
    }
}
