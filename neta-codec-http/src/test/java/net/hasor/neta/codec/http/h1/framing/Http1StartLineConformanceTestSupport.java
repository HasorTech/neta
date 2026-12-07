/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1StartLineConformanceTestSupport extends AbstractHttpTest {
    void request(String method, String target, String version, int error) throws Throwable {
        verify(true, requestWire(method, target, version), error, o -> {
            HttpRequest request = (HttpRequest) o;
            assertEquals(method, request.method().name());
            assertEquals(target, request.uri());
            assertSame(normalizedVersion(version), request.protocolVersion());
        }, true);
    }

    void response(String version, String status, String reason, int error) throws Throwable {
        verify(false, version + " " + status + " " + reason + "\r\nContent-Length: 0\r\n\r\n", error, o -> {
            HttpResponse response = (HttpResponse) o;
            assertEquals(Integer.parseInt(status), response.status().code());
            assertEquals(reason, response.reasonText());
            assertArrayEquals(reason.getBytes(StandardCharsets.ISO_8859_1), response.status().reasonPhraseBytes());
            assertSame(normalizedVersion(version), response.protocolVersion());
            if (Integer.parseInt(status) >= 600) {
                assertTrue(response.status().isServerError());
            }
        }, true);
    }

    private static HttpVersion normalizedVersion(String version) {
        return version.substring(version.indexOf('.') + 1).chars().allMatch(value -> value == '0') ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
    }

    void verify(boolean request, String wire, int error, Consumer<HttpObject> check, boolean everySplit) throws Throwable {
        autoCloseNeta(neta -> {
            int[] boundaries = everySplit ? IntStream.rangeClosed(0, wire.length()).toArray() : new int[] { 0, 1, wire.length() / 2, wire.length() - 3, wire.length() };
            for (int split : boundaries) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ProtoConfig bounded = new ProtoConfig();
                    bounded.setRcvSlotSize(1);
                    if (request) {
                        ctx.addLastDecoder("decode", bounded, new HttpRequestDecoder());
                        ctx.addLastDecoder("aggregate", bounded, new HttpRequestAggregator());
                    } else {
                        ctx.addLastDecoder("decode", bounded, new HttpResponseDecoder());
                        ctx.addLastDecoder("aggregate", bounded, new HttpResponseAggregator());
                    }
                }, request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());

                List<HttpObject> out = new ArrayList<>();
                List<HttpObject> replies = new ArrayList<>();

                try {
                    out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(0, split), false)));
                    replies.addAll(receiveAndOutBound(pipe));
                    if (split < wire.length() && replies.isEmpty() && pipe.channelInboundErrors().isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(split), true)));
                        replies.addAll(receiveAndOutBound(pipe));
                    }
                    String label = "split=" + split + " wire=" + wire;
                    if (error != 0) {
                        assertTrue(out.isEmpty(), label);
                        if (request) {
                            assertEquals(1, replies.size(), label);
                            FullHttpResponse response = assertInstanceOf(FullHttpResponse.class, replies.get(0), label);
                            assertEquals(error, response.status().code(), label);
                            if (error == 505) {
                                assertEquals("text/plain", response.getString(HttpHeaderNames.CONTENT_TYPE), label);
                                assertEquals(Integer.toString(response.content().readableBytes()), response.getString(HttpHeaderNames.CONTENT_LENGTH), label);
                                assertEquals("Unsupported HTTP major version for this connection. Use HTTP/1.0 or HTTP/1.1.", utf8(response.content()), label);
                            }
                        } else {
                            assertInstanceOf(HttpProtocolException.class, pipe.channelInboundErrors().peek(), label + " errors=" + pipe.channelInboundErrors());
                            assertEquals(error, ((HttpProtocolException) pipe.channelInboundErrors().peek()).status().code(), label);
                        }
                    } else {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), label + " errors=" + pipe.channelInboundErrors());
                        assertTrue(replies.isEmpty(), label);
                        assertEquals(1, out.size(), label);

                        check.accept(out.get(0));
                    }
                } finally {
                    free(out);
                    free(replies);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    static String requestWire(String method, String target, String version) {
        return method + " " + target + " " + version + "\r\nHost: example.test\r\nContent-Length: 0\r\n\r\n";
    }

    static ByteBuf bytes(String wire, boolean direct) {
        byte[] data = wire.getBytes(StandardCharsets.ISO_8859_1);
        if (!direct) {
            return ByteBuf.wrap(data);
        }

        ByteBuffer buffer = ByteBuffer.allocateDirect(data.length);
        buffer.put(data).flip();
        return ByteBuf.wrap(buffer).asReadOnly();
    }
}
