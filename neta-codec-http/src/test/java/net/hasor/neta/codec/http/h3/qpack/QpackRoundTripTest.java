/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.util.List;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.h3.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QpackRoundTripTest extends Http3CodecTestSupport {
    @Test
    public void testQpackEncodeDecodeRoundTrip() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        DefaultHttpHeaders original = new DefaultHttpHeaders();
        original.addHeader(":method", "GET");
        original.addHeader(":path", "/");
        original.addHeader(":scheme", "https");
        original.addHeader(":authority", "example.com");
        original.addHeader("accept", "text/html");
        original.addHeader("user-agent", "test");

        byte[] encoded = encoder.encode(original);
        assertNotNull(encoded);
        assertTrue(encoded.length > 0);

        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
        assertEquals("GET", decoded.getString(":method"));
        assertEquals("/", decoded.getString(":path"));
        assertEquals("https", decoded.getString(":scheme"));
        assertEquals("example.com", decoded.getString(":authority"));
        assertEquals("text/html", decoded.getString("accept"));
        assertEquals("test", decoded.getString("user-agent"));
    }

    @Test
    public void testQpackStaticTableIndexedEncoding() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader(":method", "GET");
        headers.addHeader(":path", "/");
        headers.addHeader(":scheme", "https");

        byte[] encoded = encoder.encode(headers);
        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);

        assertEquals("GET", decoded.getString(":method"));
        assertEquals("/", decoded.getString(":path"));
        assertEquals("https", decoded.getString(":scheme"));
    }

    @Test
    public void testQpackLargeHeaderValue() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        StringBuilder largeValue = new StringBuilder();

        for (int i = 0; i < 500; i++) {
            largeValue.append("abcdefghij");
        }

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("x-large-header", largeValue.toString());

        byte[] encoded = encoder.encode(headers);
        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
        assertEquals(largeValue.toString(), decoded.getString("x-large-header"));
    }

    @Test
    public void testQpackEmptyHeaders() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        byte[] encoded = encoder.encode(headers);
        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
        assertEquals(0, decoded.headerSize());
    }

    @Test
    public void testQpackMultipleHeadersWithSameName() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("x-multi", "value1");
        headers.addHeader("x-multi", "value2");
        headers.addHeader("x-multi", "value3");

        byte[] encoded = encoder.encode(headers);
        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
        List<String> values = decoded.getValues("x-multi");
        assertEquals(3, values.size());
        assertTrue(values.contains("value1"));
        assertTrue(values.contains("value2"));
        assertTrue(values.contains("value3"));
    }

    @Test
    public void testQpackPseudoHeaders() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        QpackDecoder decoder = new QpackDecoder(4096, 65536);

        // Response pseudo-headers
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader(":status", "200");
        headers.addHeader("content-type", "text/plain");

        byte[] encoded = encoder.encode(headers);
        HttpHeaders decoded = decoder.decode(encoded, 0, encoded.length);
        assertEquals("200", decoded.getString(":status"));
        assertEquals("text/plain", decoded.getString("content-type"));
    }

    @Test
    public void testQpackStaticTableLookup() {
        // Verify static table entries for common values
        assertEquals(17, QpackStaticTable.findIndex(":method", "GET"));
        assertEquals(20, QpackStaticTable.findIndex(":method", "POST"));
        assertEquals(1, QpackStaticTable.findIndex(":path", "/"));
        assertEquals(23, QpackStaticTable.findIndex(":scheme", "https"));
        assertEquals(25, QpackStaticTable.findIndex(":status", "200"));
        assertEquals(27, QpackStaticTable.findIndex(":status", "404"));
    }

    @Test
    public void testQpackStaticTableNameLookup() {
        assertTrue(QpackStaticTable.findNameIndex(":method") >= 0);
        assertTrue(QpackStaticTable.findNameIndex(":path") >= 0);
        assertTrue(QpackStaticTable.findNameIndex(":scheme") >= 0);
        assertTrue(QpackStaticTable.findNameIndex(":status") >= 0);
        assertTrue(QpackStaticTable.findNameIndex("content-type") >= 0);
        assertEquals(-1, QpackStaticTable.findNameIndex("x-nonexistent"));
    }

    @Test
    public void testQpackInvalidStaticIndexUsesCompressionException() {
        QpackDecoder decoder = new QpackDecoder(4096, 65536);
        try {
            decoder.decode(new byte[] { 0x00, 0x00, (byte) 0xFF, 0x40 }, 0, 4);
            fail("expected compression exception");
        } catch (QpackDecodingException e) {
            assertTrue(e.getMessage().contains("static table index out of range"));
        }
    }
}
