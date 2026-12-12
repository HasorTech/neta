/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.h3.QpackDecoder;
import net.hasor.neta.codec.http.h3.QpackEncoder;
import net.hasor.neta.codec.http.h3.QpackHuffman;
import org.junit.jupiter.api.Test;
import tech.kwik.qpack.Decoder;
import tech.kwik.qpack.Encoder;
import tech.kwik.qpack.impl.Huffman;
import static org.junit.jupiter.api.Assertions.*;

/**
 * 以 Kwik 的 QPACK 实现作为独立实现对照（陪练）。
 * <p>
 * Kwik 的编码器只使用静态表和字面量，解码器不支持动态表相关的表示，因此这里覆盖的是字段区段的基础编码：
 * 前缀、五种字段行中的静态表部分、N 位前缀的字符串长度，以及开启和关闭 Huffman 两种字符串形式。
 */
class QpackKwikInteropTest extends QpackTestSupport {
    private static final List<List<Map.Entry<String, String>>> SAMPLES = List.of(//
            List.of(entry(":method", "GET"), entry(":scheme", "https"), entry(":path", "/"), entry(":authority", "www.example.com")),//
            List.of(entry(":method", "GET"), entry(":scheme", "https"), entry(":path", "/index.html"), entry(":authority", "www.example.com"),//
                    entry("accept-encoding", "gzip, deflate, br"), entry("user-agent", "Mozilla/5.0 (X11; Linux x86_64)")),//
            List.of(entry(":status", "200"), entry("content-type", "text/html; charset=utf-8"), entry("content-length", "1234"),//
                    entry("date", "Mon, 21 Oct 2013 20:13:21 GMT"), entry("cache-control", "private"),//
                    entry("location", "https://www.example.com"), entry("custom-key", "custom-value")),//
            List.of(entry(":status", "302"), entry("location", "https://www.example.com")),//
            List.of(entry(":status", "404"), entry("access-control-allow-methods", "get, post, options"), entry("x-frame-options", "sameorigin")));

    private static Map.Entry<String, String> entry(String name, String value) {
        return new AbstractMap.SimpleImmutableEntry<>(name, value);
    }

    private static HttpHeaders headersOf(List<Map.Entry<String, String>> fields) {
        String[] pairs = new String[fields.size() * 2];
        for (int i = 0; i < fields.size(); i++) {
            pairs[i * 2] = fields.get(i).getKey();
            pairs[i * 2 + 1] = fields.get(i).getValue();
        }
        return headers(pairs);
    }

    private static byte[] kwikEncode(boolean huffman, List<Map.Entry<String, String>> fields) {
        Encoder encoder = Encoder.newBuilder().useHuffmanEncoding(huffman).build();
        ByteBuffer buffer = encoder.compressHeaders(fields);
        buffer.flip(); // compressHeaders leaves the position at the end of the written bytes
        byte[] section = new byte[buffer.remaining()];
        buffer.get(section);
        return section;
    }

    private static List<Map.Entry<String, String>> kwikDecode(byte[] section) throws IOException {
        return Decoder.newBuilder().build().decodeStream(new ByteArrayInputStream(section));
    }

    @Test
    void netaDecodesFieldSectionsEncodedByKwik() {
        for (boolean huffman : new boolean[] { false, true }) {
            for (List<Map.Entry<String, String>> sample : SAMPLES) {
                byte[] section = kwikEncode(huffman, sample);
                assertFields(headersOf(sample), new QpackDecoder().decode(section, 0, section.length));
            }
        }
    }

    @Test
    void kwikDecodesFieldSectionsEncodedByNeta() throws IOException {
        for (boolean huffman : new boolean[] { false, true }) {
            QpackEncoder encoder = new QpackEncoder(0, huffman);
            for (List<Map.Entry<String, String>> sample : SAMPLES) {
                assertEquals(sample, kwikDecode(encoder.encode(headersOf(sample))));
            }
        }
    }

    @Test
    void huffmanCodingIsActuallyExercised() {
        // Huffman must make a difference for the field sections that contain literals,
        // otherwise the tests above prove nothing about it. The last sample is fully indexed.
        for (List<Map.Entry<String, String>> sample : SAMPLES.subList(0, 4)) {
            assertTrue(kwikEncode(true, sample).length < kwikEncode(false, sample).length, "Kwik: " + sample);
            QpackEncoder plain = new QpackEncoder(0, false);
            QpackEncoder huffman = new QpackEncoder(0, true);
            assertTrue(huffman.encode(headersOf(sample)).length < plain.encode(headersOf(sample)).length, "Neta: " + sample);
        }
    }

    @Test
    void netaEncodesTheSameHuffmanOctetsAsKwik() {
        Huffman kwik = Huffman.getInstance();
        Random random = new Random(7541);
        for (int round = 0; round < 500; round++) {
            byte[] text = new byte[1 + random.nextInt(200)];
            random.nextBytes(text);
            // Kwik decodes to a String, so compare through the ISO-8859-1 text it produces.
            assertArrayEquals(kwik.encode(text), QpackHuffman.encode(text, 0, text.length), "round " + round);
            assertEquals(kwik.decode(QpackHuffman.encode(text, 0, text.length)), QpackHuffman.text(QpackHuffman.encode(text, 0, text.length), 0, QpackHuffman.encodedLength(text, 0, text.length)));
        }
    }
}
