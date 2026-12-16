/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHandshakeMetadataTest extends AbstractWebSocketTest {
    @Test
    public void aggregationModesCaptureAndResetActualScheme() {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (String scheme : new String[] { null, "https", "web+demo" }) {
                for (int mode = 0; mode < 3; mode++) {
                    HttpMessageParts parts = new HttpMessageParts();
                    DefaultFullHttpRequest request = request();
                    request.protocolVersion(version).scheme(scheme);
                    try {
                        if (mode == 0) {
                            parts.appendRequest(request);
                        } else if (mode == 1) {
                            parts.appendBorrowedRequest(request);
                        } else {
                            parts.appendOwnedRequest(request);
                        }

                        assertEquals(version, parts.protocolVersion());
                        assertEquals(scheme, parts.scheme());

                        parts.headersView().release();
                        parts.reset();

                        assertNull(parts.protocolVersion());
                        assertNull(parts.scheme());
                        assertFalse(parts.isActive());
                    } finally {
                        parts.reset();
                        request.release();
                    }
                }
            }
        }
    }

    @Test
    public void extensionCopyRetainsMetadataAndOwnsItsHeaders() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader("host", "actual.test");
        WebSocketHandshakeRequest request = WebSocketHandshakeRequest.fromOwnedHeaders(WebSocketVersion.V13, "/chat", "chat", "first, second", headers, HttpVersion.HTTP_2_0, "https").streamId(7);
        WebSocketHandshakeRequest copy = new WebSocketServerHandshakeDuplex(WebSocketVersion.V13).copyHandshakeRequest(request, "first");

        try {
            request.release();
            assertEquals(HttpVersion.HTTP_2_0, copy.protocolVersion());
            assertEquals("https", copy.scheme());
            assertEquals(7, copy.streamId());
            assertEquals("first", copy.requestedExtensions());
            assertEquals("actual.test", copy.header("host"));
        } finally {
            request.release();
            copy.release();
        }
    }

    @Test
    public void manualSnapshotDoesNotInventHttpMetadata() {
        WebSocketHandshakeRequest request = new WebSocketHandshakeRequest(WebSocketVersion.V13, "/chat", null, null);
        try {
            assertNull(request.protocolVersion());
            assertNull(request.scheme());
        } finally {
            request.release();
        }
    }

    @Test
    public void fullHandshakeExposesStartLineMetadataWithoutForwardedSubstitution() throws Throwable {
        verifySnapshot(false);
    }

    @Test
    public void splitHandshakeExposesStartLineMetadataWithoutForwardedSubstitution() throws Throwable {
        verifySnapshot(true);
    }

    @Test
    public void completedFullHandshakeRetainsMetadataAfterInputRelease() throws Throwable {
        verifyCompletedSnapshot(false);
    }

    @Test
    public void completedSplitHandshakeRetainsMetadataAfterInputRelease() throws Throwable {
        verifyCompletedSnapshot(true);
    }

    private void verifyCompletedSnapshot(boolean split) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asServer());

            receiveHandshake(pipe, split);

            boolean found = false;
            for (SoEvent event : pipe.channelEvents()) {
                if (event.getData() instanceof WebSocketHandshakeEvent handshake) {
                    assertEquals(HttpMethod.GET, handshake.requestMethod());
                    assertEquals(HttpVersion.HTTP_1_1, handshake.requestProtocolVersion());
                    assertEquals("HtTpS", handshake.requestScheme());
                    found = true;
                }
            }
            assertTrue(found, "completed handshake event");
            drainQueue(pipe.channelOutbound());
        });
    }

    private void verifySnapshot(boolean split) throws Throwable {
        autoCloseNeta(neta -> {
            List<String> observed = new ArrayList<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, (scope, request, reply) -> {
                observed.add(request.protocolVersion().text());
                observed.add(request.scheme());
                observed.add(request.header("x-forwarded-proto"));
                reply.reject(HttpStatus.FORBIDDEN);
            })), VrtSoConfig.asServer());

            receiveHandshake(pipe, split);
            assertEquals(List.of("HTTP/1.1", "HtTpS", "http"), observed);
            List<Object> response = drainQueue(pipe.channelOutbound());
            assertEquals(403, ((HttpResponse) response.get(0)).status().code());
        });
    }

    private void receiveHandshake(VirtualPipe pipe, boolean split) {
        DefaultFullHttpRequest request = request();
        request.scheme("HtTpS");
        if (split) {
            DefaultHttpRequest line = new DefaultHttpRequest(request);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.appendHeaders(request);
            request.release();
            receiveAndIntBound(pipe, line, headers, new DefaultLastHttpContent(ByteBuf.EMPTY));
        } else {
            receiveAndIntBound(pipe, request);
        }
    }

    private static DefaultFullHttpRequest request() {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.setHeader("Host", "localhost");
        request.setHeader("Upgrade", "websocket");
        request.setHeader("Connection", "Upgrade");
        request.setHeader("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
        request.setHeader("Sec-WebSocket-Version", "13");
        request.setHeader("X-Forwarded-Proto", "http");
        return request;
    }
}
