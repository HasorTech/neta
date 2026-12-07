/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HpackNeverIndexedTest {
    private static final String PASSWORD = "100870617373776f726406736563726574";

    @Test
    public void mixedSensitiveAndOrdinaryValuesKeepIndependentRepresentations() {
        HttpHeaders normal = new DefaultHttpHeaders().addHeader("password", "secret");
        HttpHeaders mixed = new DefaultHttpHeaders().addHeader("password", "secret", true).addHeader("password", "secret");

        try {
            HpackEncoder encoder = new HpackEncoder(4096);
            HpackDecoder decoder = new HpackDecoder(4096, 8192);
            byte[] warm = encoder.encode(normal);
            decoder.decode(warm, 0, warm.length).release();
            byte[] encoded = encoder.encode(mixed);
            assertNeverIndexed(encoded);
            assertEquals(0xbe, encoded[encoded.length - 1] & 255, "ordinary field still references the warm entry");
            HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
            try {
                List<Boolean> flags = new ArrayList<>();
                decoded.forEachHeader((name, value, sensitive) -> flags.add(sensitive));
                assertEquals(List.of(true, false), flags);
            } finally {
                decoded.release();
            }
        } finally {
            normal.release();
            mixed.release();
        }
    }

    @Test
    public void sensitiveValueDoesNotCreateADynamicEntry() {
        HttpHeaders sensitive = new DefaultHttpHeaders().addHeader("password", "secret", true);
        HttpHeaders ordinary = new DefaultHttpHeaders().addHeader("password", "secret");

        try {
            HpackEncoder encoder = new HpackEncoder(4096);
            assertNeverIndexed(encoder.encode(sensitive));
            assertEquals(0x40, encoder.encode(ordinary)[0] & 255);
            assertEquals(0xbe, encoder.encode(ordinary)[0] & 255);
        } finally {
            sensitive.release();
            ordinary.release();
        }
    }

    @Test
    public void directBufferEncodingPreservesSensitivity() {
        HttpHeaders fields = decode(PASSWORD);
        ByteBuf target = ByteBuf.wrap(new byte[256], true);

        try {
            int length = new HpackEncoder(4096).encodeTo(fields, target);
            target.markWriter();
            assertEquals(length, target.readableBytes());
            byte[] encoded = new byte[length];
            target.readBytes(encoded);
            assertNeverIndexed(encoded);
        } finally {
            fields.release();
            target.release();
        }
    }

    @Test
    public void decodedLiteralPreservesNeverIndexedOnEveryEncoding() {
        HttpHeaders fields = decode(PASSWORD);
        try {
            HpackEncoder encoder = new HpackEncoder(4096);
            for (int i = 0; i < 3; i++) {
                assertNeverIndexed(encoder.encode(fields));
            }
        } finally {
            fields.release();
        }
    }

    @Test
    public void appendPreservesNeverIndexedAfterSourceRelease() {
        HttpHeaders source = decode(PASSWORD);
        HttpHeaders copy = new DefaultHttpHeaders();

        try {
            copy.appendHeaders(source);
        } finally {
            source.release();
        }

        try {
            assertNeverIndexed(new HpackEncoder(4096).encode(copy));
        } finally {
            copy.release();
        }
    }

    @Test
    public void fullRequestConstructorPreservesNeverIndexed() {
        HttpHeaders source = decode(PASSWORD);
        FullHttpRequest request;
        try {
            request = new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/"), new HttpHeaders[] { source }, ByteBuf.EMPTY);
        } finally {
            source.release();
        }

        try {
            assertNeverIndexed(new HpackEncoder(4096).encode(request));
        } finally {
            request.release();
        }
    }

    @Test
    public void fullResponseConstructorPreservesNeverIndexed() {
        HttpHeaders source = decode(PASSWORD);
        FullHttpResponse response;
        try {
            response = new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK), ByteBuf.EMPTY, source);
        } finally {
            source.release();
        }

        try {
            assertNeverIndexed(new HpackEncoder(4096).encode(response));
        } finally {
            response.release();
        }
    }

    @Test
    public void staticExactMatchCannotOverrideNeverIndexed() {
        HttpHeaders fields = decode("1203474554");
        try {
            assertEquals("GET", fields.getString(":method"));
            assertNeverIndexed(new HpackEncoder(4096).encode(fields));
        } finally {
            fields.release();
        }
    }

    @Test
    public void literalWithIndexedNameUsesTheValueOnTheWire() {
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        for (boolean huffman : new boolean[] { false, true }) {
            for (String method : new String[] { "GET", "POST", "PoSt", "PATCH", "" }) {
                byte[] value = huffman ? HpackHuffman.encode(method) : method.getBytes(StandardCharsets.US_ASCII);
                // Index 3 names :method. Its table value, POST, need not match this literal.
                byte[] literal = new byte[value.length + 2];
                literal[0] = 0x13;
                literal[1] = (byte) ((huffman ? 0x80 : 0) | value.length);
                System.arraycopy(value, 0, literal, 2, value.length);

                HttpHeaders fields = decoder.decode(literal, 0, literal.length);
                try {
                    assertEquals(method, fields.getString(":method"));
                    assertNeverIndexed(new HpackEncoder(4096).encode(fields));
                } finally {
                    fields.release();
                }
            }
        }
    }

    @Test
    public void dynamicExactMatchCannotOverrideNeverIndexed() {
        HttpHeaders fields = decode(PASSWORD);
        HttpHeaders normal = new DefaultHttpHeaders().addHeader("password", "secret");

        try {
            HpackEncoder encoder = new HpackEncoder(4096);
            encoder.encode(normal);
            assertNeverIndexed(encoder.encode(fields));
        } finally {
            fields.release();
            normal.release();
        }
    }

    @Test
    public void withoutIndexingPolicyDoesNotDowngradeNeverIndexed() {
        HttpHeaders fields = decode(PASSWORD);
        try {
            assertNeverIndexed(new HpackEncoder(4096, false).encode(fields));
        } finally {
            fields.release();
        }
    }

    private static HttpHeaders decode(String hex) {
        byte[] bytes = HexFormat.of().parseHex(hex);
        return new HpackDecoder(4096, 8192).decode(bytes, 0, bytes.length);
    }

    private static void assertNeverIndexed(byte[] bytes) {
        assertTrue(bytes.length > 0);
        assertEquals(0x10, bytes[0] & 0xf0, "literal must remain never-indexed");
    }
}
