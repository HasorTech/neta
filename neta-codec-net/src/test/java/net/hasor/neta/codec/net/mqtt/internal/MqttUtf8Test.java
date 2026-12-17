/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.internal;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.codec.net.mqtt.MqttException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MqttUtf8Test {
    @Test
    void encodedLengthCountsUtf8Bytes() {
        assertEquals(0, MqttUtf8.encodedLength(""));
        assertEquals(1, MqttUtf8.encodedLength("a"));
        assertEquals(2, MqttUtf8.encodedLength("\u00A2"));
        assertEquals(3, MqttUtf8.encodedLength("中"));
        // Specification example: LATIN CAPITAL LETTER A followed by U+2A6D4 encodes as 41 F0 AA 9B 94.
        String example = "A" + new String(Character.toChars(0x2A6D4));
        assertEquals(5, MqttUtf8.encodedLength(example));
        assertArrayEquals(new byte[] { 0x41, (byte) 0xF0, (byte) 0xAA, (byte) 0x9B, (byte) 0x94 }, example.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void encodeRejectsNullCharacter() {
        assertThrows(MqttException.class, () -> MqttUtf8.encodedLength("a\u0000b"));
    }

    @Test
    void encodeRejectsUnpairedSurrogates() {
        assertThrows(MqttException.class, () -> MqttUtf8.encodedLength("\uD83D"));
        assertThrows(MqttException.class, () -> MqttUtf8.encodedLength("\uDE00"));
        assertThrows(MqttException.class, () -> MqttUtf8.encodedLength("\uD83Da"));
        assertDoesNotThrow(() -> MqttUtf8.encodedLength("\uD83D\uDE00"));
    }

    @Test
    void decodeAcceptsWellFormedStrings() {
        String text = "héllo 中 \uD83D\uDE00 \uFEFF";
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        assertEquals(text, MqttUtf8.decode(bytes, 0, bytes.length));
        // A byte order mark is a regular U+FEFF character and must not be stripped.
        byte[] bom = new byte[] { (byte) 0xEF, (byte) 0xBB, (byte) 0xBF };
        assertEquals("\uFEFF", MqttUtf8.decode(bom, 0, bom.length));
    }

    @Test
    void decodeRejectsIllFormedBytes() {
        // 0xC0 0x80 is an overlong encoding of U+0000.
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { (byte) 0xC0, (byte) 0x80 }, 0, 2));
        // 0xED 0xA0 0x80 encodes a UTF-16 surrogate.
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, 0, 3));
        // 0xF4 0x90 0x80 0x80 is beyond U+10FFFF.
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 }, 0, 4));
        // 0x80 alone is a stray continuation byte.
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { (byte) 0x80 }, 0, 1));
        // 0xC3 without its continuation byte.
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { (byte) 0xC3 }, 0, 1));
    }

    @Test
    void decodeRejectsNullCharacter() {
        assertThrows(MqttException.class, () -> MqttUtf8.decode(new byte[] { 'a', 0, 'b' }, 0, 3));
    }
}
