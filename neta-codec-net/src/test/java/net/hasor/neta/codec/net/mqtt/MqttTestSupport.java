/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.bytebuf.ByteBuf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Hex based wire vectors for the MQTT tests. Bytes are written as
 * {@code "10 0F 00 04"} with optional spaces.
 * @author 赵永春 (zyc@hasor.net)
 */
final class MqttTestSupport {
    private MqttTestSupport() {
    }

    /** Returns a ByteBuf holding the bytes of the hex string. */
    static ByteBuf wire(String hex) {
        return ByteBuf.wrap(hexBytes(hex));
    }

    /** Asserts that the buffer holds exactly the bytes of the hex string. */
    static void assertWire(String hex, ByteBuf buffer) {
        byte[] expected = hexBytes(hex);
        byte[] actual = new byte[buffer.readableBytes()];
        buffer.getBytes(buffer.readerIndex(), actual);
        assertEquals(expected.length, actual.length, "byte count of " + hex);
        assertArrayEquals(expected, actual, "bytes of " + hex);
    }

    private static byte[] hexBytes(String hex) {
        String compact = hex.replace(" ", "");
        assertEquals(0, compact.length() % 2, "hex string has an odd length: " + hex);

        byte[] bytes = new byte[compact.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) Integer.parseInt(compact.substring(i * 2, i * 2 + 2), 16);
        }
        return bytes;
    }
}
