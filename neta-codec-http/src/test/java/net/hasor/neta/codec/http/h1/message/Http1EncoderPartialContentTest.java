/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http1EncoderPartialContentTest extends Http1EncoderSyntaxTestSupport {
    @Test
    public void partialContentPreservesValidSingleRanges() throws Throwable {
        for (String range : List.of("bytes 2-4/10", "ByTeS 2-4/*", "bytes 9223372036854775808-9223372036854775810/9223372036854775811", "bytes 99999999999999999999-100000000000000000001/*", "exampleunit 1.2-4.3/25", "exampleunit 0-99/100")) {
            assertPartialContent("application/octet-stream", range, "abc");
        }
        assertPartialContent(null, "bytes 0002-004/00010", "abc");
    }

    @Test
    public void partialContentRejectsContentLengthContradictionInFullAndStagedHeaders() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (String body : List.of("ab", "abcd")) {
                DefaultFullHttpResponse fixed = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ascii(body));
                fixed.addHeader("Content-Range", "bytes 2-4/10");
                fixed.addHeader("Content-Length", Integer.toString(body.length()));
                rejected(false, fixed);

                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                    free(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT)));
                    expectRejection(pipe, new DefaultLastHttpHeaders().addHeader("Content-Range", "bytes 2-4/10").addHeader("Content-Length", Integer.toString(body.length())));
                });
            }
        }
    }

    @Test
    public void partialContentUsesCloseDelimitedFramingWithoutInspectingTheRange() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (String remainder : List.of("b", "bc", "bcd")) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                    String headers = text(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT), new DefaultLastHttpHeaders().addHeader("Content-Range", "bytes 2-4/10")));
                    assertTrue(headers.contains("\r\nContent-Range: bytes 2-4/10\r\n"), headers);
                    assertFalse(StringUtils.containsIgnoreCase(headers, "Content-Length:"), headers);
                    assertEquals("a", text(sendAndOutBound(pipe, new DefaultHttpContent(ascii("a")))));

                    assertEquals(remainder, text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii(remainder)))));
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                });
            }
        }
    }

    @Test
    public void partialContentBodyLengthCountsContentOctetsBeforeChunkFraming() throws Throwable {
        DefaultFullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ascii("abc"));
        full.addHeader("Content-Range", "bytes 2-4/10").addHeader("Transfer-Encoding", "chunked");
        String fullWire = encoded(false, full);
        assertTrue(fullWire.endsWith("\r\n\r\n3\r\nabc\r\n0\r\n\r\n"), fullWire);

        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
            String stagedWire = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT), new DefaultLastHttpHeaders().addHeader("Content-Range", "bytes 2-4/10").addHeader("Transfer-Encoding", "chunked"), new DefaultHttpContent(ascii("a")), new DefaultHttpContent(ascii("bc")), new DefaultTrailerHttpHeaders().addHeader("X-End", "yes"), new DefaultLastHttpContent(ByteBuf.EMPTY)));
            assertTrue(stagedWire.endsWith("\r\n\r\n1\r\na\r\n2\r\nbc\r\n0\r\nX-End: yes\r\n\r\n"), stagedWire);
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        });
    }

    @Test
    public void partialContentBodyLengthDistinguishesContentCodingFromTransferCoding() throws Throwable {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write("abc".getBytes(StandardCharsets.US_ASCII));
        }
        byte[] compressed = bytes.toByteArray();
        String payload = new String(compressed, StandardCharsets.ISO_8859_1);

        DefaultFullHttpResponse contentCoded = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(compressed));
        contentCoded.addHeader("Content-Encoding", "gzip").addHeader("Content-Length", Integer.toString(compressed.length));
        contentCoded.addHeader("Content-Range", "bytes 0-" + (compressed.length - 1) + "/*");
        String contentWire = encoded(false, contentCoded);
        assertTrue(contentWire.endsWith("\r\n\r\n" + payload), contentWire);

        DefaultFullHttpResponse transferCoded = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(compressed));
        transferCoded.addHeader("Content-Range", "bytes 0-2/*");
        transferCoded.addHeader("Transfer-Encoding", "gzip").addHeader("Transfer-Encoding", "ChUnKeD");
        String transferWire = encoded(false, transferCoded);
        assertTrue(transferWire.endsWith("\r\n\r\n" + Integer.toHexString(compressed.length) + "\r\n" + payload + "\r\n0\r\n\r\n"), transferWire);

        DefaultFullHttpResponse mismatched = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(compressed));
        mismatched.addHeader("Content-Encoding", "gzip").addHeader("Content-Length", Integer.toString(compressed.length));
        mismatched.addHeader("Content-Range", "bytes 0-2/*");
        rejected(false, mismatched);
    }

    @Test
    public void partialContentPreservesTransferCodedBytes() throws Throwable {
        byte[] plaintext = "abc".getBytes(StandardCharsets.US_ASCII);
        byte[] representation = encodeRangeBody(plaintext, "gzip");
        byte[] transferred = encodeRangeBody(representation, "gzip");
        for (int length : List.of(representation.length, plaintext.length, transferred.length)) {
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, ByteBuf.wrap(transferred));
            response.addHeader(HttpHeaderNames.CONTENT_RANGE, "bytes 0-" + (length - 1) + "/*");
            response.addHeader(HttpHeaderNames.CONTENT_ENCODING, "gzip");
            response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "gzip, chunked");

            String wire = encoded(false, response);
            assertTrue(wire.endsWith("\r\n\r\n" + codedChunk(transferred) + "0\r\n\r\n"), wire);
        }
    }

    @Test
    public void partialContentBodyLengthPreservesHeadMetadataWithoutSendingContent() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
                free(receiveAndIntBound(pipe, ascii("HEAD / " + version.text() + "\r\nHost: localhost\r\n\r\n")));
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ByteBuf.EMPTY);
                response.addHeader("Content-Range", "bytes 2-4/10").addHeader("Content-Length", "3");
                String wire = text(sendAndOutBound(pipe, response));
                assertTrue(wire.startsWith(version.text() + " 206 Partial Content\r\n"), wire);
                assertTrue(StringUtils.containsIgnoreCase(wire, "\r\ncontent-length: 3\r\n"), wire);
                assertTrue(StringUtils.isEmpty(StringUtils.substringAfter(wire, "\r\n\r\n")), wire);
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            });
        }
    }

    @Test
    public void partialContentRequiresAValidSatisfiedSingleRange() throws Throwable {
        for (String range : new String[] { null, "", "bytes */10", "bytes 4-2/10", "bytes 2-4/4", "bytes 2-4", "bytes 9223372036854775808-9223372036854775810/9223372036854775810" }) {
            rejectPartialContent("application/octet-stream", range);
        }
    }
}
