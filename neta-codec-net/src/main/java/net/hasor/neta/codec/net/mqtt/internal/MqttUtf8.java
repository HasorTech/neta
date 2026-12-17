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

/**
 * Encodes and decodes the MQTT UTF-8 Encoded String data type (specification 1.5.3).
 * <p>
 * Besides being well-formed UTF-8 as defined by RFC 3629, an MQTT string must
 * not carry the null character {@code U+0000}. Java's own decoder replaces
 * malformed input with {@code U+FFFD} instead of failing, so the bytes are
 * validated explicitly before they are turned into a {@link String}. A leading
 * byte order mark is a regular {@code U+FEFF} character and is preserved.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttUtf8 {
    private MqttUtf8() {
    }

    /**
     * Returns the number of bytes of the UTF-8 encoding of the text.
     * @param text text to encode
     * @return the number of UTF-8 bytes
     * @throws MqttException MALFORMED_PACKET when the text contains {@code U+0000} or an unpaired surrogate
     */
    public static int encodedLength(CharSequence text) {
        int length = 0;
        int chars = text.length();

        for (int i = 0; i < chars; i++) {
            char c = text.charAt(i);
            if (c == 0) {
                throw MqttException.malformed("UTF-8 string contains U+0000");
            }
            if (c < 0x80) {
                length += 1;
            } else if (c < 0x800) {
                length += 2;
            } else if (Character.isHighSurrogate(c)) {
                // A supplementary code point is four bytes written with two chars.
                if (i + 1 >= chars || !Character.isLowSurrogate(text.charAt(i + 1))) {
                    throw MqttException.malformed("UTF-8 string contains an unpaired surrogate");
                }
                length += 4;
                i++;
            } else if (Character.isLowSurrogate(c)) {
                throw MqttException.malformed("UTF-8 string contains an unpaired surrogate");
            } else {
                length += 3;
            }
        }

        if (length > 65535) {
            throw MqttException.malformed("UTF-8 string exceeds 65535 bytes");
        }
        return length;
    }

    /**
     * Decodes bytes as an MQTT string.
     * @param bytes source array
     * @param offset offset of the first byte
     * @param length number of bytes
     * @return the decoded text
     * @throws MqttException MALFORMED_PACKET when the bytes are not well-formed UTF-8 or contain {@code U+0000}
     */
    public static String decode(byte[] bytes, int offset, int length) {
        int end = offset + length;

        for (int i = offset; i < end; ) {
            int first = bytes[i] & 0xFF;
            if (first < 0x80) {
                if (first == 0) {
                    throw MqttException.malformed("UTF-8 string contains U+0000");
                }
                i++;
                continue;
            }

            // Number of continuation bytes, and the range accepted for the first of them.
            // The ranges reject overlong forms, surrogates and code points beyond U+10FFFF.
            int continuations;
            int lowest = 0x80;
            int highest = 0xBF;
            if (first >= 0xC2 && first <= 0xDF) {
                continuations = 1;
            } else if (first >= 0xE0 && first <= 0xEF) {
                continuations = 2;
                if (first == 0xE0) {
                    lowest = 0xA0;
                } else if (first == 0xED) {
                    highest = 0x9F;
                }
            } else if (first >= 0xF0 && first <= 0xF4) {
                continuations = 3;
                if (first == 0xF0) {
                    lowest = 0x90;
                } else if (first == 0xF4) {
                    highest = 0x8F;
                }
            } else {
                throw MqttException.malformed("UTF-8 string is not well-formed at byte " + (i - offset));
            }

            if (i + continuations >= end) {
                throw MqttException.malformed("UTF-8 string ends inside a multi-byte sequence");
            }

            int second = bytes[i + 1] & 0xFF;
            if (second < lowest || second > highest) {
                throw MqttException.malformed("UTF-8 string is not well-formed at byte " + (i - offset));
            }
            for (int k = 2; k <= continuations; k++) {
                int follower = bytes[i + k] & 0xFF;
                if (follower < 0x80 || follower > 0xBF) {
                    throw MqttException.malformed("UTF-8 string is not well-formed at byte " + (i - offset + k));
                }
            }

            i += continuations + 1;
        }

        return new String(bytes, offset, length, StandardCharsets.UTF_8);
    }
}
