/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1EncoderSyntaxTestSupport extends AbstractHttpTest {
    static byte[] encodeRangeBody(byte[] body, String coding) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (OutputStream stream = StringUtils.equalsIgnoreCase(coding, "deflate") ? new DeflaterOutputStream(bytes) : new GZIPOutputStream(bytes)) {
            stream.write(body);
        }
        return bytes.toByteArray();
    }

    static String codedChunk(byte[] bytes) {
        return Integer.toHexString(bytes.length) + "\r\n" + new String(bytes, StandardCharsets.ISO_8859_1) + "\r\n";
    }

    void assertPartialContent(String contentType, String range, String body) throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            DefaultFullHttpResponse full = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ascii(body));
            full.addHeader("Content-Length", String.valueOf(body.length()));
            if (contentType != null) {
                full.addHeader("Content-Type", contentType);
            }
            if (range != null) {
                full.addHeader("Content-Range", range);
            }
            String wire = encoded(false, full);
            assertTrue(wire.startsWith(version.text() + " 206 Partial Content\r\n"), wire);
            if (contentType == null) {
                assertFalse(wire.contains("\r\nContent-Type:"), wire);
            } else {
                assertTrue(wire.contains("\r\nContent-Type: " + contentType + "\r\n"), wire);
            }
            if (range == null) {
                assertFalse(StringUtils.substringBefore(wire, "\r\n\r\n").contains("\r\nContent-Range:"), wire);
            } else {
                assertTrue(wire.contains("\r\nContent-Range: " + range + "\r\n"), wire);
            }
            assertTrue(wire.endsWith("\r\n\r\n" + body), wire);

            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                HttpHeaders first = new DefaultHttpHeaders().addHeader("Content-Length", String.valueOf(body.length()));
                if (contentType != null) {
                    first.addHeader("Content-Type", contentType);
                }
                LastHttpHeaders last = new DefaultLastHttpHeaders();
                if (range != null) {
                    last.addHeader("Content-Range", range);
                }
                String staged = text(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT), first, last, new DefaultLastHttpContent(ascii(body))));
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                assertEquals(wire, staged);
            });
        }
    }

    void rejectPartialContent(String contentType, String range) throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            DefaultFullHttpResponse full = new DefaultFullHttpResponse(version, HttpStatus.PARTIAL_CONTENT, ascii("abc"));
            full.addHeader("Content-Length", "3").addHeader("Content-Type", contentType);
            if (range != null) {
                full.addHeader("Content-Range", range);
            }
            rejected(false, full);

            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", new HttpResponseEncoder()), VrtSoConfig.asServer());
                HttpHeaders first = new DefaultHttpHeaders().addHeader("Content-Length", "3");
                LastHttpHeaders last = new DefaultLastHttpHeaders();
                last.addHeader("Content-Type", contentType);
                if (range != null) {
                    last.addHeader("Content-Range", range);
                }
                String prefix = text(sendAndOutBound(pipe, new DefaultHttpResponse(version, HttpStatus.PARTIAL_CONTENT), first));
                assertTrue(prefix.startsWith(version + " 206 "), prefix);
                assertFalse(prefix.contains("\r\n\r\n"), "206 header block was completed before validation");
                expectRejection(pipe, last);
            });
        }
    }

    HttpHeaders message(boolean request) {
        return message(request, HttpVersion.HTTP_1_1);
    }

    HttpHeaders message(boolean request, HttpVersion version) {
        HttpHeaders message = request ? new DefaultFullHttpRequest(version, HttpMethod.POST, "/output", ascii("body")) : new DefaultFullHttpResponse(version, HttpStatus.OK, ascii("body"));
        if (request) {
            message.addHeader(HttpHeaderNames.HOST, "example.test");
        }
        message.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
        return message;
    }

    String encoded(boolean request, HttpObject message) throws Throwable {
        StringBuilder result = new StringBuilder();
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());

            List<ByteBuf> output = sendAndOutBound(pipe, message);

            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());

                for (ByteBuf part : output) {
                    result.append(part.getString(0, part.readableBytes(), StandardCharsets.ISO_8859_1));
                }
            } finally {
                free(output);
            }
        });
        return result.toString();
    }

    void rejected(boolean request, HttpObject message) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());

            ByteBuf body = ((HttpContent) message).content();
            long active = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            expectRejection(pipe, message);

            assertEquals(0, body.refCnt(), "source body not released");
            assertEquals(active - 1, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "temporary output retained after releasing the one source buffer");
        });
    }

    void expectRejection(VirtualPipe pipe, HttpObject message) throws Throwable {
        Throwable failure = null;
        try {
            pipe.channel().sendData(message).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            failure = e.getCause();
        }

        List<ByteBuf> output = drainQueue(pipe.channelOutbound());
        try {
            assertTrue(output.isEmpty(), "invalid object reached wire");
            if (!(failure instanceof HttpProtocolException)) {
                assertTrue(waitUntil(() -> pipe.channelOutboundErrors().stream().anyMatch(HttpProtocolException.class::isInstance), 3000), "missing protocol failure; send=" + failure + "; events=" + pipe.channelOutboundErrors());
                failure = pipe.channelOutboundErrors().stream().filter(HttpProtocolException.class::isInstance).findFirst().orElse(null);
            }
            assertInstanceOf(HttpProtocolException.class, failure, "not a protocol failure: " + failure);
        } finally {
            free(output);
        }
    }
}
