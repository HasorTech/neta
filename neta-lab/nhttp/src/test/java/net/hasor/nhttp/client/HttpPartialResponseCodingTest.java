/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpPartialResponseCodingTest {
    private static final byte[] ONE  = "a".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] MIME = multipart(1);

    @Test
    public void acceptsOneZlibStreamAndMultipleGzipMembersInReverseCodingOrder() throws IOException {
        int split = MIME.length / 2;
        byte[] members = concatenate(gzip(Arrays.copyOfRange(MIME, 0, split)), gzip(Arrays.copyOfRange(MIME, split, MIME.length)));
        HttpRangeBody result = inspectMultipart(deflate(members), "DeFlAtE", "X-GzIp", 1024);
        assertTrue(result.multipart());
        assertEquals(1, result.parts().size());
        assertArrayEquals(ONE, result.parts().get(0).bodyBytes());
    }

    @Test
    public void rejectsGzipTailBytesIncompleteAdditionalMemberAndReservedFlags() throws IOException {
        byte[] encoded = gzip(MIME);
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(concatenate(encoded, new byte[] { 0 }), null, "gzip", 1024));
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(concatenate(encoded, new byte[] { 0x1f }), null, "gzip", 1024));

        byte[] reserved = encoded.clone();
        reserved[3] |= 0x20;
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(reserved, null, "gzip", 1024));

        for (int index : new int[] { encoded.length - 8, encoded.length - 4 }) {
            byte[] broken = encoded.clone();
            broken[index] ^= 1;
            assertThrows(HttpProtocolException.class, () -> inspectMultipart(broken, null, "gzip", 1024));
        }
    }

    @Test
    public void rejectsZlibTrailersAndAdditionalStreams() throws IOException {
        byte[] encoded = deflate(MIME);
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(concatenate(encoded, new byte[] { 0 }), "deflate", null, 1024));
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(concatenate(encoded, encoded), "deflate", null, 1024));

        byte[] broken = encoded.clone();
        broken[broken.length - 1] ^= 1;
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(broken, "deflate", null, 1024));
        assertThrows(HttpProtocolException.class, () -> inspectMultipart(Arrays.copyOf(encoded, encoded.length - 1), "deflate", null, 1024));
    }

    @Test
    public void keepsTheLimitAtEachStageIncludingBeforeSmallerFinalOutput() throws IOException {
        byte[] emptyMember = gzip(new byte[0]);
        byte[] memberList = concatenate(emptyMember, emptyMember, emptyMember, emptyMember, emptyMember, emptyMember, gzip(MIME));
        byte[] outer = deflate(memberList);
        int limit = Math.max(MIME.length, outer.length);
        assertTrue(memberList.length > limit);

        HttpContentTooLargeException overflow = assertThrows(HttpContentTooLargeException.class, () -> inspectMultipart(outer, "deflate", "gzip", limit));
        assertEquals(limit, overflow.limit());
        assertEquals(memberList.length, overflow.actual());
        assertArrayEquals(ONE, inspectMultipart(outer, "deflate", "gzip", memberList.length).parts().get(0).bodyBytes());
    }

    @Test
    public void countIsCumulativeAndAcceptsAnExactLimit() throws IOException {
        byte[] mime = multipart(9500);
        byte[] encoded = gzip(mime);
        int limit = mime.length - 1;
        assertTrue(limit > 8192);

        HttpContentTooLargeException overflow = assertThrows(HttpContentTooLargeException.class, () -> inspectMultipart(encoded, null, "gzip", limit));
        assertEquals(limit, overflow.limit());
        assertEquals(mime.length, overflow.actual());
        assertEquals(9500, inspectMultipart(encoded, null, "gzip", mime.length).parts().get(0).length());
    }

    @Test
    public void preservesSinglePartRepresentationCodingAndOpaqueRangeUnits() throws IOException {
        byte[] representation = gzip(ONE);
        byte[] transmitted = deflate(representation);
        HttpHeaders headers = new DefaultHttpHeaders().addHeader("Content-Encoding", "gzip").addHeader("Transfer-Encoding", "deflate");
        try {
            headers.setHeader("Content-Range", "bytes 0-" + (representation.length - 1) + "/" + representation.length);
            assertArrayEquals(representation, HttpRangeBody.inspect(HttpMethod.GET, headers, transmitted, 1024).parts().get(0).bodyBytes());

            headers.setHeader("Content-Range", "exampleunit 1.2-4.3/25");
            HttpRangeBody.Part part = HttpRangeBody.inspect(HttpMethod.GET, headers, transmitted, 1024).parts().get(0);
            assertEquals("exampleunit", part.rangeUnit());
            assertNull(part.firstByte());
            assertArrayEquals(representation, part.bodyBytes());
        } finally {
            headers.release();
        }
    }

    private static HttpRangeBody inspectMultipart(byte[] source, String transfer, String content, int limit) {
        HttpHeaders headers = new DefaultHttpHeaders().addHeader("Content-Type", "multipart/byteranges; boundary=b");
        if (transfer != null) {
            headers.addHeader("Transfer-Encoding", transfer);
        }
        if (content != null) {
            headers.addHeader("Content-Encoding", content);
        }

        try {
            byte[] before = source.clone();
            try {
                return HttpRangeBody.inspect(HttpMethod.GET, headers, source, limit);
            } finally {
                assertArrayEquals(before, source);
            }
        } finally {
            headers.release();
        }
    }

    private static byte[] multipart(int length) {
        String mime = "--b\r\nContent-Range: bytes 0-" + (length - 1) + "/" + length + "\r\n\r\n" + "a".repeat(length) + "\r\n--b--\r\n";
        return mime.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] gzip(byte[] bytes) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (GZIPOutputStream output = new GZIPOutputStream(buffer)) {
            output.write(bytes);
        }
        return buffer.toByteArray();
    }

    private static byte[] deflate(byte[] bytes) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DeflaterOutputStream output = new DeflaterOutputStream(buffer)) {
            output.write(bytes);
        }
        return buffer.toByteArray();
    }

    private static byte[] concatenate(byte[]... inputs) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (byte[] input : inputs) {
            output.writeBytes(input);
        }
        return output.toByteArray();
    }
}
