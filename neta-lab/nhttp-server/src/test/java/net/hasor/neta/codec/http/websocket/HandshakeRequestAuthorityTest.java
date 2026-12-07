/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.connector.HandshakeRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "secure={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HandshakeRequestAuthorityTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean    secure;
    private       NetManager manager;
    private       NetChannel channel;

    public HandshakeRequestAuthorityTest(boolean secure) {
        this.secure = secure;
    }

    @BeforeEach
    public void open() throws Exception {
        this.manager = new NetManager();
        this.channel = this.manager.connectSync(new VrtSocketAddress(1), ctx -> {
        }, VrtSoConfig.asServer());
    }

    @AfterEach
    public void close() throws Exception {
        this.manager.shutdown();
    }

    @Test
    public void bracketedAuthorityKeepsItsHostAndPortSeparate() {
        int defaultPort = this.secure ? 443 : 80;
        for (String host : new String[] { "example.test", "[::1]", "[2001:db8::1]", "[v1.a:b]" }) {
            for (String port : new String[] { "", ":", ":8443", ":65536", ":2147483647" }) {
                String authority = " \t" + host + port + "\t ";
                WebSocketHandshakeEvent event = event(authority);

                try {
                    HandshakeRequest request = new HandshakeRequest(event, this.channel, this.secure, null);
                    assertEquals(host, request.getHost());
                    assertEquals(port.length() < 2 ? defaultPort : Integer.parseInt(port.substring(1)), request.getPort());
                    assertEquals(authority, request.getHeader("Host"));
                } finally {
                    event.release();
                }
            }
        }
    }

    @Test
    public void absentAuthorityKeepsItsExistingDefault() {
        for (String authority : new String[] { null, "", " \t" }) {
            WebSocketHandshakeEvent event = event(authority);
            try {
                HandshakeRequest request = new HandshakeRequest(event, this.channel, this.secure, null);
                assertEquals(authority == null ? null : "", request.getHost());
                assertEquals(this.secure ? 443 : 80, request.getPort());
            } finally {
                event.release();
            }
        }
    }

    @Test
    public void unrepresentablePortsCannotBecomeTheDefaultPort() {
        for (String authority : new String[] { "example.test:2147483648", "[::1]:2147483648" }) {
            WebSocketHandshakeEvent event = event(authority);
            try {
                HandshakeRequest request = new HandshakeRequest(event, this.channel, this.secure, null);
                assertThrows(HttpBadRequestException.class, request::getPort);
            } finally {
                event.release();
            }
        }
    }

    private static WebSocketHandshakeEvent event(String authority) {
        WebSocketContextImpl context = new WebSocketContextImpl(true, null, 13, "/chat", authority, null, Collections.emptyList(), Collections.emptyList(), HttpMethod.GET, HttpVersion.HTTP_1_1, null);
        return new WebSocketHandshakeEvent(0, context);
    }

    @Test
    public void unknownOpeningMetadataIsNotInventedFromStreamOrTransport() {
        WebSocketHandshakeEvent event = new WebSocketHandshakeEvent(3, new WebSocketContextImpl(true, null, 13, "/chat", "localhost", null, Collections.emptyList()));
        try {
            HandshakeRequest request = new HandshakeRequest(event, this.channel, this.secure, null);
            assertNull(request.getMethod());
            assertNull(request.getProtocol());
            assertNull(request.getScheme());
            assertEquals(-1, request.getPort());
            assertEquals(this.secure, request.isSecure());
        } finally {
            event.release();
        }
    }

    @Test
    public void absoluteTargetKeepsRawQueryAndOverridesHostAndTransport() {
        WebSocketHandshakeEvent event = new WebSocketHandshakeEvent(0, new WebSocketContextImpl(true, null, 13, "http://[v1.a:b]/chat%3Fpart?x=%2F", "ignored.test:8443", null, Collections.emptyList(), Collections.emptyList(), HttpMethod.GET, HttpVersion.HTTP_1_1, null));
        try {
            HandshakeRequest request = new HandshakeRequest(event, this.channel, this.secure, null);
            assertEquals("GET", request.getMethod());
            assertEquals("HTTP/1.1", request.getProtocol());
            assertEquals("http", request.getScheme());
            assertEquals("[v1.a:b]", request.getHost());
            assertEquals(80, request.getPort());
            assertEquals("/chat%3Fpart", request.getRequestPath());
            assertEquals("x=%2F", request.getQueryString());
            assertEquals("/", request.getParameter("x"));
            assertEquals("ignored.test:8443", request.getHeader("Host"));
        } finally {
            event.release();
        }
    }
}
