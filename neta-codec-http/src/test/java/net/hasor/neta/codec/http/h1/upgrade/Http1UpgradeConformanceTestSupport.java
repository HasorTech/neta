/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1UpgradeConformanceTestSupport extends AbstractHttpTest {
    static final String SWITCH = "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: echo/1\r\n\r\n";

    private final boolean oneSlot;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    Http1UpgradeConformanceTestSupport(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    void assertServerRejects(String request, FullHttpResponse response) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta, false);
            try {
                free(receiveAndIntBound(pipe, ascii(request)));
                try {
                    free(sendAndOutBound(pipe, response));
                } catch (Exception expected) {
                    // The protocol error is also observable on the production outbound event path.
                }

                assertFalse(pipe.channelOutboundErrors().isEmpty(), "invalid server upgrade was accepted");
                assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    VirtualPipe client(NetManager neta) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ctx.addLast("http", limits(), new HttpClientDuplex());
            ctx.addLastDecoder("aggregate", limits(), new HttpResponseAggregator());
        }, VrtSoConfig.asClient());
    }

    VirtualPipe server(NetManager neta) throws Throwable {
        return server(neta, true);
    }

    VirtualPipe server(NetManager neta, boolean aggregate) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ctx.addLast("http", limits(), new HttpServerDuplex());
            if (aggregate) {
                ctx.addLastDecoder("aggregate", limits(), new HttpRequestAggregator());
            }
        }, VrtSoConfig.asServer());
    }

    private ProtoConfig limits() {
        ProtoConfig config = new ProtoConfig();
        if (this.oneSlot) {
            config.setRcvSlotSize(1);
            config.setSndSlotSize(1);
        }
        return config;
    }

    static FullHttpRequest offer(HttpVersion version) {
        FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.GET, "/upgrade");
        request.addHeader(HttpHeaderNames.HOST, "localhost");
        request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive, Upgrade");
        request.addHeader(HttpHeaderNames.UPGRADE, "unused/2, echo/1");
        return request;
    }

    static FullHttpResponse switching() {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS);
        response.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        response.addHeader(HttpHeaderNames.UPGRADE, "echo/1");
        return response;
    }

    static LastHttpHeaders bodyOffer() {
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader(HttpHeaderNames.HOST, "localhost");
        headers.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        headers.addHeader(HttpHeaderNames.UPGRADE, "echo/1");
        headers.addHeader(HttpHeaderNames.EXPECT, "100-continue");
        headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
        return headers;
    }

    static String requestHead(HttpVersion version, boolean body) {
        return (body ? "POST" : "GET") + " /upgrade " + version.text() + "\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: echo/1\r\n" + (body ? "Expect: 100-continue\r\nContent-Length: 3\r\n" : "") + "\r\n";
    }

    static void assertResponseAndRaw(List<HttpObject> objects, int index, String expected) {
        assertTrue(objects.size() > index, objects.toString());
        assertInstanceOf(FullHttpResponse.class, objects.get(index));
        FullHttpResponse response = (FullHttpResponse) objects.get(index);
        assertEquals(101, response.status().code());
        assertEquals(0, response.content().readableBytes());
        assertRaw(objects, index + 1, expected);
    }

    static void assertRaw(List<HttpObject> objects, int start, String expected) {
        StringBuilder actual = new StringBuilder();
        for (int i = start; i < objects.size(); i++) {
            HttpObject object = objects.get(i);
            assertInstanceOf(HttpByteBuf.class, object, "HTTP object in upgraded stream: " + object.getClass());
            ByteBuf content = ((HttpByteBuf) object).content();
            actual.append(content.getString(0, content.readableBytes(), StandardCharsets.ISO_8859_1));
        }

        assertEquals(expected, actual.toString());
    }
}
