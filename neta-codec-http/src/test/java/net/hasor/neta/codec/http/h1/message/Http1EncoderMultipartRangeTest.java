/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http1EncoderMultipartRangeTest extends Http1EncoderSyntaxTestSupport {
    private static final String MULTIPART_RANGE_TYPE = "multipart/byteranges; boundary=range";

    private static final String MIME_START = "--range\r\n";

    private static final String MIME_END = "\r\n--range--\r\n";

    @Test
    public void multipartPartialContentPreservesAQuotedBoundaryWithoutAnOuterRange() throws Throwable {
        String body = "--a:b\r\nContent-Range: bytes 0-0/3\r\n\r\na\r\n--a:b\r\nContent-Range: bytes 2-2/3\r\n\r\nc\r\n--a:b--\r\n";
        assertPartialContent("MuLtIpArT/BYTERANGES; BOUNDARY=\"a:b\"", null, body);
    }

    @Test
    public void multipartPartialContentRequiresABoundaryAndForbidsAnOuterRange() throws Throwable {
        rejectPartialContent("multipart/byteranges", null);
        rejectPartialContent("multipart/byteranges; boundary=\"\"", null);
        rejectPartialContent("multipart/byteranges; boundary=\"part@1\"", null);
        rejectPartialContent("multipart/byteranges; boundary=a; BOUNDARY=b", null);
        rejectPartialContent("multipart/byteranges; boundary=a", "bytes 2-4/10");
    }

    @Test
    public void multipartPartialContentPreservesPayloadAcrossSingleByteWrites() throws Throwable {
        String payload = "A\r\n--rangX\r\nZ\r\n";
        String body = "preamble\r\n" + MIME_START + "Content-Range: bytes 0-" + (payload.length() - 1) + "/100\r\n\r\n" + payload + "\r\n" + MIME_START + "Content-Range: bytes 30-30/100\r\n\r\nx" + MIME_END + "epilogue";
        assertPartialContent(MULTIPART_RANGE_TYPE, null, body);
        assertPartialContent(MULTIPART_RANGE_TYPE, null, MIME_START + "Content-Range: exampleunit 1.2-4.3/25\r\n\r\nopaque" + MIME_END);

        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                String headers = text(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT), fixedMultipartHeaders(body.length())));
                assertTrue(headers.endsWith("\r\n\r\n"), headers);

                StringBuilder content = new StringBuilder();
                for (int offset = 0; offset < body.length(); offset++) {
                    content.append(text(sendAndOutBound(pipe, new DefaultHttpContent(ascii(body.substring(offset, offset + 1))))));
                }
                assertEquals(body, content.toString());
                assertTrue(text(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY))).isEmpty());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            });
        }
    }

    @Test
    public void multipartPartialContentPreservesKnownFixedContentCodingsAcrossWrites() throws Throwable {
        byte[] mime = rangePart("bytes 0-2/9", "abc");
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (String coding : List.of("gzip", "X-GzIp", "deflate")) {
                byte[] coded = encodeRangeBody(mime, coding);
                DefaultFullHttpResponse full = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(coded));
                full.addHeader(HttpHeaderNames.CONTENT_TYPE, MULTIPART_RANGE_TYPE);
                full.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(coded.length));
                full.addHeader(HttpHeaderNames.CONTENT_ENCODING, coding);
                String wire = encoded(false, full);
                assertTrue(wire.endsWith("\r\n\r\n" + new String(coded, StandardCharsets.ISO_8859_1)), wire);

                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                    free(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT), fixedMultipartHeaders(coded.length).addHeader(HttpHeaderNames.CONTENT_ENCODING, coding)));

                    // Split the coding header and the end of its integrity trailer across writes.
                    int[] offsets = { 0, 1, coded.length - 1, coded.length };
                    for (int i = 1; i < offsets.length; i++) {
                        byte[] part = Arrays.copyOfRange(coded, offsets[i - 1], offsets[i]);
                        assertArrayEquals(part, bytes(sendAndOutBound(pipe, new DefaultHttpContent(ByteBuf.wrap(part))).toArray(new ByteBuf[0])));
                    }
                    assertTrue(text(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY))).isEmpty());
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                });
            }
        }
    }

    @Test
    public void multipartPartialContentPreservesTransferAndContentCodings() throws Throwable {
        List<byte[]> parts = List.of(rangePart("bytes 0-2/9", "abc"), rangePart("exampleunit 1.2-4.3/25", "opaque"));
        for (byte[] mime : parts) {
            byte[] coded = transferCodedRangeBody(mime);
            DefaultFullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(coded));
            full.addHeader(HttpHeaderNames.CONTENT_TYPE, MULTIPART_RANGE_TYPE);
            full.addHeader(HttpHeaderNames.CONTENT_ENCODING, "gzip, deflate");
            full.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "gzip");
            full.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
            String wire = encoded(false, full);
            assertTrue(wire.endsWith("\r\n\r\n" + codedChunk(coded) + "0\r\n\r\n"), wire);
        }
    }

    @Test
    public void multipartPartialContentPreservesExtensionContentCoding() throws Throwable {
        byte[] extension = rangePart("bytes 0-2/9", "abc");
        for (int i = 0; i < extension.length; i++) {
            extension[i] ^= (byte) 0xFF;
        }
        byte[] coded = encodeRangeBody(extension, "gzip");

        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            DefaultFullHttpResponse full = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(coded));
            full.addHeader(HttpHeaderNames.CONTENT_TYPE, MULTIPART_RANGE_TYPE);
            full.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(coded.length));
            full.addHeader(HttpHeaderNames.CONTENT_ENCODING, "example-transform, gzip");
            String wire = encoded(false, full);
            assertTrue(wire.endsWith("\r\n\r\n" + new String(coded, StandardCharsets.ISO_8859_1)), wire);
        }
    }

    private static byte[] rangePart(String range, String payload) {
        return (MIME_START + "Content-Range: " + range + "\r\n\r\n" + payload + MIME_END).getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] transferCodedRangeBody(byte[] mime) throws IOException {
        // The two content codings come first. The unchunked transfer coding wraps them.
        byte[] representation = encodeRangeBody(encodeRangeBody(mime, "gzip"), "deflate");
        return encodeRangeBody(representation, "gzip");
    }

    private static LastHttpHeaders fixedMultipartHeaders(int length) {
        LastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader(HttpHeaderNames.CONTENT_TYPE, MULTIPART_RANGE_TYPE).addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(length));
        return headers;
    }
}
