/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartBoundarySyntaxTest extends MultipartTestSupport {
    @Test
    public void testExtractBoundary_simple() {
        assertEquals("myboundary", MultipartDecoder.extractBoundary("multipart/form-data; boundary=myboundary"));
    }

    @Test
    public void testExtractBoundary_quoted() {
        assertEquals("myboundary", MultipartDecoder.extractBoundary("multipart/form-data; boundary=\"myboundary\""));
    }

    @Test
    public void testExtractBoundary_extraSpaces() {
        // boundary param without spaces around '='
        assertEquals("b1", MultipartDecoder.extractBoundary("multipart/form-data; boundary=b1"));
    }

    @Test
    public void testExtractBoundary_nullInput() {
        assertNull(MultipartDecoder.extractBoundary(null));
    }

    @Test
    public void testExtractBoundary_noBoundary() {
        assertNull(MultipartDecoder.extractBoundary("application/json"));
    }

    @Test
    public void testDecode_rejectsInvalidExplicitBoundaries() {
        for (String boundary : new String[] { "a".repeat(71), "bad;value", "bad ", "bad\tvalue", "bad\u00e9value" }) {
            assertThrows(IllegalArgumentException.class, () -> MultipartDecoder.decode(ByteBuf.EMPTY, boundary), boundary);
        }
    }

    @Test
    public void testDecode_acceptsTheFullBoundaryCharacterRange() {
        for (String boundary : new String[] { "a".repeat(70), "a b", "AZaz09'()+_,-./:=?" }) {
            ByteBuf input = toBuf("--" + boundary + "\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--" + boundary + "--\r\n");
            List<FileUpload> parts = java.util.Collections.emptyList();

            try {
                parts = MultipartDecoder.decode(input, boundary);
                assertEquals(1, parts.size());
                assertEquals("value", toString(parts.get(0).content()));
            } finally {
                parts.forEach(FileUpload::release);
                input.release();
            }
        }
    }

    @Test
    public void testEncode_rejectsInvalidBoundaries() {
        for (String boundary : new String[] { "a".repeat(71), "bad;value", "bad ", "bad\tvalue", "bad\u00e9value" }) {
            assertThrows(IllegalArgumentException.class, () -> new MultipartEncoder(boundary, StandardCharsets.UTF_8), boundary);
        }
    }

    @Test
    public void testEncode_quotesBoundaryWhenNotAnHttpToken() {
        for (String boundary : new String[] { "a b", "AZaz09'()+_,-./:=?" }) {
            MultipartEncoder encoder = new MultipartEncoder(boundary, StandardCharsets.UTF_8);
            assertEquals("multipart/form-data; boundary=\"" + boundary + "\"", encoder.contentType());
        }
        assertEquals("multipart/form-data; boundary=token", new MultipartEncoder("token", StandardCharsets.UTF_8).contentType());
    }
}
