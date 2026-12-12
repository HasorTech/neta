/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.h3.QpackDecoder;
import net.hasor.neta.codec.http.h3.QpackEncoder;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QPACK 单元测试的辅助工具：十六进制向量、字段断言，以及把编码器和解码器接成一个回环。
 */
abstract public class QpackTestSupport {
    /** 解析 RFC 文档形式的十六进制向量，空白会被忽略。 */
    public static byte[] hex(String text) {
        StringBuilder digits = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (!Character.isWhitespace(c)) {
                digits.append(c);
            }
        }
        assertEquals(0, digits.length() % 2, "hex vector has an odd number of digits: " + text);
        byte[] data = new byte[digits.length() / 2];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) Integer.parseInt(digits.substring(i * 2, i * 2 + 2), 16);
        }
        return data;
    }

    /** 按顺序取出全部字段，每一项是 {name, value}。 */
    public static List<String[]> fields(HttpHeaders headers) {
        List<String[]> result = new ArrayList<>();
        headers.forEachHeader((name, value, sensitive) -> result.add(new String[] { name, value }));
        return result;
    }

    public static DefaultHttpHeaders headers(String... nameValuePairs) {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        for (int i = 0; i < nameValuePairs.length; i += 2) {
            headers.addHeader(nameValuePairs[i], nameValuePairs[i + 1]);
        }
        return headers;
    }

    public static void assertFields(List<String[]> expected, HttpHeaders actual) {
        List<String[]> actualFields = fields(actual);
        assertEquals(expected.size(), actualFields.size(), "field count: " + actualFields);
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i)[0], actualFields.get(i)[0], "field " + i + " name");
            assertEquals(expected.get(i)[1], actualFields.get(i)[1], "field " + i + " value");
        }
    }

    public static void assertFields(HttpHeaders expected, HttpHeaders actual) {
        assertFields(fields(expected), actual);
    }

    /**
     * 把一个 QPACK 编码器和一个解码器按连接的方式接在一起：encoder stream 和 decoder stream 上的指令
     * 会送到对端，字段区段总是先于同一轮的 encoder stream 指令到达，解码端因此可能先阻塞。
     */
    static final class Loopback {
        final QpackEncoder encoder;
        final QpackDecoder decoder;

        Loopback(int decoderCapacity, int decoderBlockedStreams, boolean useHuffman) {
            this.decoder = new QpackDecoder(decoderCapacity, Integer.MAX_VALUE);
            this.decoder.setBlockedStreamsLimit(decoderBlockedStreams);
            this.encoder = new QpackEncoder(decoderCapacity, useHuffman);
            this.encoder.configure(decoderCapacity, decoderBlockedStreams);
        }

        /** 把两个方向上尚未送达的指令全部送到对端。 */
        void flush() {
            byte[] instructions = this.encoder.takeInstructions();
            if (instructions != null) {
                this.decoder.receiveEncoderStream(instructions, 0, instructions.length);
            }
            byte[] acknowledgments = this.decoder.takeInstructions();
            if (acknowledgments != null) {
                this.encoder.receiveDecoderStream(acknowledgments, 0, acknowledgments.length);
            }
        }

        /** 编码一组字段并交给解码器，指令到达之后如果字段区段已经不再阻塞就重新解码。 */
        HttpHeaders exchange(long streamId, HttpHeaders headers) {
            byte[] section = this.encoder.encodeSection(streamId, headers);
            HttpHeaders decoded = this.decoder.decodeSection(streamId, section, 0, section.length, null);
            this.flush();
            if (decoded == null) {
                decoded = this.decoder.decodeSection(streamId, section, 0, section.length, null);
                this.flush();
            }
            return decoded;
        }
    }
}
