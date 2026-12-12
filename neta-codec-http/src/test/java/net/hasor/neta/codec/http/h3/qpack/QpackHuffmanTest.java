/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import net.hasor.neta.codec.http.h3.QpackDecodingException;
import net.hasor.neta.codec.http.h3.QpackHuffman;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QPACK 的 Huffman 编码直接使用 RFC 7541 附录 B 的表，这里用 RFC 7541 附录 C 的向量和随机数据验证。
 */
class QpackHuffmanTest extends QpackTestSupport {
    private static byte[] octets(String text) {
        return text.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static void assertEncoded(String text, String vector) {
        byte[] raw = octets(text);
        byte[] expected = hex(vector);
        assertEquals(expected.length, QpackHuffman.encodedLength(raw, 0, raw.length), "encoded length of " + text);
        assertArrayEquals(expected, QpackHuffman.encode(raw, 0, raw.length), "encoding of " + text);
        assertEquals(text, QpackHuffman.text(expected, 0, expected.length), "decoding of " + text);
    }

    @Test
    void rfc7541AppendixCVectors() {
        // C.4.1, C.6.1 and C.6.2 of RFC 7541.
        assertEncoded("www.example.com", "f1e3 c2e5 f23a 6ba0 ab90 f4ff");
        assertEncoded("302", "6402");
        assertEncoded("private", "aec3 771a 4b");
        assertEncoded("Mon, 21 Oct 2013 20:13:21 GMT", "d07a be94 1054 d444 a820 0595 040b 8166 e082 a62d 1bff");
        assertEncoded("https://www.example.com", "9d29 ad17 1863 c78f 0b97 c8e9 ae82 ae43 d3");
        assertEncoded("no-cache", "a8eb 1064 9cbf");
        assertEncoded("custom-key", "25a8 49e9 5ba9 7d7f");
        assertEncoded("custom-value", "25a8 49e9 5bb8 e8b4 bf");
    }

    @Test
    void emptyStringHasNoOctets() {
        assertEquals(0, QpackHuffman.encodedLength(new byte[0], 0, 0));
        assertArrayEquals(new byte[0], QpackHuffman.encode(new byte[0], 0, 0));
        assertArrayEquals(new byte[0], QpackHuffman.decode(new byte[0], 0, 0));
    }

    @Test
    void roundTripsEveryOctetValueInEveryAlignment() {
        // Every symbol followed by every other symbol covers each possible bit alignment of the table.
        byte[] data = new byte[256 * 256];
        for (int i = 0; i < 256; i++) {
            for (int j = 0; j < 256; j++) {
                data[i * 256 + j] = (byte) j;
            }
        }
        byte[] encoded = QpackHuffman.encode(data, 0, data.length);
        assertEquals(QpackHuffman.encodedLength(data, 0, data.length), encoded.length);
        assertArrayEquals(data, QpackHuffman.decode(encoded, 0, encoded.length));
    }

    @Test
    void roundTripsRandomOctets() {
        Random random = new Random(20261208);
        for (int round = 0; round < 200; round++) {
            byte[] data = new byte[1 + random.nextInt(4096)];
            random.nextBytes(data);
            byte[] encoded = QpackHuffman.encode(data, 0, data.length);
            // The encoded form never exceeds the input size, because the longest code is 30 bits for 8.
            assertArrayEquals(data, QpackHuffman.decode(encoded, 0, encoded.length), "round " + round);
        }
    }

    @Test
    void honoursOffsetAndLength() {
        byte[] data = new byte[] { 9, 'a', 'b', 'c', 9 };
        byte[] whole = QpackHuffman.encode(data, 1, 3);
        assertArrayEquals(octets("abc"), QpackHuffman.decode(new byte[] { 9, whole[0], whole[1], 9 }, 1, 2));
        assertEquals(whole.length, QpackHuffman.encodedLength(data, 1, 3));
    }

    @Test
    void acceptsPaddingOfEveryLegalLength() {
        // 'a' has the five bit code 00011, so repeating it covers a padding of every length from none to seven.
        assertEncoded("a", "1f");
        assertEncoded("aa", "18ff");
        assertEncoded("aaa", "18c7");
        assertEncoded("aaaa", "18c63f");
        assertEncoded("aaaaa", "18c631ff");
        assertEncoded("aaaaaa", "18c6318f");
        assertEncoded("aaaaaaa", "18c6318c7f");
        assertEncoded("aaaaaaaa", "18c6318c63");
        // '0' has the five bit code 00000.
        assertEncoded("0", "07");
    }

    @Test
    void rejectsEosSymbol() {
        // The EOS symbol is thirty bits of ones.
        assertThrows(QpackDecodingException.class, () -> QpackHuffman.decode(new byte[] { -1, -1, -1, -1 }, 0, 4));
    }

    @Test
    void rejectsPaddingLongerThanSevenBits() {
        // '0' followed by eleven bits of ones: the padding is longer than one octet minus one.
        assertThrows(QpackDecodingException.class, () -> QpackHuffman.decode(new byte[] { 0x07, -1 }, 0, 2));
    }

    @Test
    void rejectsPaddingThatIsNotAllOnes() {
        // '0' followed by 110, which is not a prefix of EOS.
        assertThrows(QpackDecodingException.class, () -> QpackHuffman.decode(new byte[] { 0x06 }, 0, 1));
        // '0' followed by 00, which is a truncated symbol.
        assertThrows(QpackDecodingException.class, () -> QpackHuffman.decode(new byte[] { 0x00 }, 0, 1));
    }

    @Test
    void rejectsInputThatEndsInsideASymbol() {
        // The first octet of "custom-key" alone leaves the last symbol incomplete.
        byte[] encoded = QpackHuffman.encode(octets("custom-key"), 0, 10);
        assertThrows(QpackDecodingException.class, () -> QpackHuffman.decode(encoded, 0, encoded.length - 1));
    }
}
