/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.handshake;
import java.util.Base64;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.cookie.DefaultCookie;
import net.hasor.neta.codec.http.websocket.AbstractWebSocketTest;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHandshakeRequestTest extends AbstractWebSocketTest {
    private static final String WS_URI = "ws://example.com/chat";

    private static final String LEGACY_URI = "ws://example.com/legacy";

    @Test
    public void testLegacyGeneratedKeysSurviveHeaderTrimming() {
        for (int i = 0; i < 1024; i++) {
            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V0, LEGACY_URI);
            try {
                for (String name : new String[] { HttpHeaderNames.SEC_WEBSOCKET_KEY1, HttpHeaderNames.SEC_WEBSOCKET_KEY2 }) {
                    String key = request.getString(name);
                    assertEquals(key, key.trim());
                    long digits = 0;
                    int spaces = 0;

                    for (int j = 0; j < key.length(); j++) {
                        char ch = key.charAt(j);
                        if (ch == ' ') {
                            spaces++;
                        } else if (ch >= '0' && ch <= '9') {
                            digits = digits * 10 + ch - '0';
                        }
                    }

                    assertTrue(spaces > 0);
                    assertEquals(0, digits % spaces);
                }
            } finally {
                request.release();
            }
        }
    }

    @Test
    public void testHandshakeRequestDefaults() {
        HttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);

        assertInstanceOf(FullHttpRequest.class, request);
        FullHttpRequest fullRequest = (FullHttpRequest) request;
        assertEquals(HttpVersion.HTTP_1_1, fullRequest.protocolVersion());
        assertEquals(HttpMethod.GET, fullRequest.method());
        assertEquals("/chat", fullRequest.uri());
        assertEquals("example.com", fullRequest.getString(HttpHeaderNames.HOST));
        assertEquals("websocket", fullRequest.getString(HttpHeaderNames.UPGRADE));
        assertEquals("Upgrade", fullRequest.getString(HttpHeaderNames.CONNECTION));
        assertEquals("http://example.com", fullRequest.getString(HttpHeaderNames.ORIGIN));
        String handshakeKey = fullRequest.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY);
        assertNotNull(handshakeKey);
        assertEquals(16, Base64.getDecoder().decode(handshakeKey).length);
        assertEquals("13", fullRequest.getString(HttpHeaderNames.SEC_WEBSOCKET_VERSION));
        assertEquals("0", fullRequest.getString(HttpHeaderNames.CONTENT_LENGTH));
        assertEquals(0, fullRequest.content().readableBytes());
    }

    @Test
    public void testHandshakeRequestUsesAbsoluteUriAuthority() {
        HttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, "wss://prod.example.com:8443/chat?room=blue");

        FullHttpRequest fullRequest = (FullHttpRequest) request;
        assertEquals("/chat?room=blue", fullRequest.uri());
        assertEquals("prod.example.com:8443", fullRequest.getString(HttpHeaderNames.HOST));
        assertEquals("https://prod.example.com:8443", fullRequest.getString(HttpHeaderNames.ORIGIN));
    }

    @Test
    public void testAbsoluteHandshakeAuthorityKeepsExplicitPortAcrossVersions() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("hOsT", "different.example");
        headers.addHeader(":authority", "another.example");
        String uri = "wss://name:secret@[::1]:443/chat";
        FullHttpRequest http1 = WebSocketUtils.createHandshake(WebSocketVersion.V13, uri, headers);
        FullHttpRequest http2 = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, uri, headers);
        try {
            for (FullHttpRequest request : new FullHttpRequest[] { http1, http2 }) {
                assertEquals("[::1]:443", request.getString(HttpHeaderNames.HOST));
                assertNull(request.getString(HttpHeaderNames.PSEUDO_AUTHORITY));
                assertEquals("https://[::1]", request.getString(HttpHeaderNames.ORIGIN));
            }
        } finally {
            http2.release();
            http1.release();
            headers.release();
        }
    }

    @Test
    public void testRepeatedHandshakeTargetKeepsIndependentRandomKeys() {
        FullHttpRequest first = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
        FullHttpRequest second = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);

        assertEquals(first.uri(), second.uri());
        assertEquals(first.getString(HttpHeaderNames.HOST), second.getString(HttpHeaderNames.HOST));
        assertEquals(first.getString(HttpHeaderNames.ORIGIN), second.getString(HttpHeaderNames.ORIGIN));
        String firstKey = first.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY);
        String secondKey = second.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY);
        assertNotEquals(firstKey, secondKey);
        assertEquals(16, Base64.getDecoder().decode(firstKey).length);
        assertEquals(16, Base64.getDecoder().decode(secondKey).length);
    }

    @Test
    public void testLegacyHandshakeRequestUsesRandomChallengeMaterial() {
        FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V0, LEGACY_URI);

        String key1 = request.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY1);
        String key2 = request.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY2);
        assertNotNull(key1);
        assertNotNull(key2);
        assertTrue(key1.indexOf(' ') >= 0);
        assertTrue(key2.indexOf(' ') >= 0);
        assertEquals(8, request.content().readableBytes());
        assertEquals("8", request.getString(HttpHeaderNames.CONTENT_LENGTH));
    }

    @Test
    public void testHandshakeRequestWithHeadersAndCookies() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader(HttpHeaderNames.HOST, "example.com");
        headers.setHeader(HttpHeaderNames.ORIGIN, "https://example.com");
        headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "graphql-transport-ws");

        HttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://example.com/graphql", headers, new DefaultCookie("sid", "abc"), new DefaultCookie("lang", "zh-CN"));

        FullHttpRequest fullRequest = (FullHttpRequest) request;
        assertEquals("example.com", fullRequest.getString(HttpHeaderNames.HOST));
        assertEquals("https://example.com", fullRequest.getString(HttpHeaderNames.ORIGIN));
        assertEquals("graphql-transport-ws", fullRequest.getString(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL));
        assertEquals("sid=abc; lang=zh-CN", fullRequest.getString(HttpHeaderNames.COOKIE));
    }

    @Test
    public void testHandshakeRequestMergesCookieHeaderAndCookies() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader(HttpHeaderNames.COOKIE, "token=old");

        FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://example.com/ws", headers, new DefaultCookie("sid", "abc"));
        assertEquals("token=old; sid=abc", request.getString(HttpHeaderNames.COOKIE));
    }

    @Test
    public void testHandshakeRequestMergesAllCookieHeaderValuesAndCookies() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader(HttpHeaderNames.COOKIE, "token=old");
        headers.addHeader(HttpHeaderNames.COOKIE, "lang=zh-CN");

        FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://example.com/ws", headers, new DefaultCookie("sid", "abc"), new DefaultCookie("theme", "light"));
        assertEquals("token=old; lang=zh-CN; sid=abc; theme=light", request.getString(HttpHeaderNames.COOKIE));
    }

    @Test
    public void testHandshakeRequestReturnsFullRequestBackedByHttpRequest() {
        HttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://example.com/ws");
        assertNotNull(request);
        assertInstanceOf(FullHttpRequest.class, request);
    }
}
