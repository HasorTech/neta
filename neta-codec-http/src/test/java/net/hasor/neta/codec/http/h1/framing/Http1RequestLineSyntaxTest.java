/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.HttpRequestDecoder;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1RequestLineSyntaxTest extends Http1StartLineConformanceTestSupport {
    @Test
    public void canonicalAndExtensionMethodsKeepTheirCase() throws Throwable {
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (String method : new String[] { "GET", "get", "X!#$%&'*+-.^_`|~", "PATCH", "OPTIONS" }) {
                request(method, "/method", version, 0);
            }
        }
    }

    @Test
    public void invalidMethodsFailBeforeAnyStartObjectIsPublished() throws Throwable {
        autoCloseNeta(neta -> {
            for (String method : new String[] { "G(ET", "GE:T", "GE/T", "G\tET", "G\0ET", "G\rET", "G\u007fET", "G\u0080ET", "G\u00ffET" }) {
                String wire = requestWire(method, "/", "HTTP/1.1");
                for (int split = 0; split <= wire.length(); split++) {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("decode", new HttpRequestDecoder()), VrtSoConfig.asServer());
                    List<HttpObject> out = new ArrayList<>();

                    try {
                        out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(0, split), false)));
                        if (pipe.channelInboundErrors().isEmpty()) {
                            out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(split), true)));
                        }

                        assertTrue(out.isEmpty(), method + " split=" + split);
                        assertInstanceOf(HttpProtocolException.class, pipe.channelInboundErrors().peek());
                    } finally {
                        free(out);
                        pipe.channel().closeNow();
                    }
                }
            }
        });
    }

    @Test
    public void requestLineSeparatorsUseTheStrictSingleSpacePolicy() throws Throwable {
        for (String line : new String[] { " GET / HTTP/1.1", "GET  / HTTP/1.1", "GET /  HTTP/1.1", "GET / HTTP/1.1 ", "GET\t/ HTTP/1.1", "GET /\tHTTP/1.1", "GET / HTTP/1.1\r", "GET  HTTP/1.1" }) {
            verify(true, line + "\r\nHost: example.test\r\n\r\n", 400, null, true);
        }
    }

    @Test
    public void originAndAbsoluteTargetsArePreservedWithoutDecodingOrNormalization() throws Throwable {
        for (String target : new String[] { "/", "//two/path", "/a/../b", "/a%2Fb?x=%00&y=one+two", "/p!$&'()*+,;=:@~_-.?x=/a??", "http://example.test/p?q=v", "HTTPS://[2001:db8::1]:443/?q=v", "http://example.test", "http://[v1.example]/", "urn:example:document", "ftp://user:pass@example.test/item", "custom:/path?query", "file:///tmp/file" }) {
            request("GET", target, "HTTP/1.1", 0);
            request("GET", target, "HTTP/1.0", 0);
        }
    }

    @Test
    public void malformedTargetsCannotReachAnApplication() throws Throwable {
        for (String target : new String[] { "relative/path", "?query", "/a#fragment", "/a%", "/a%0", "/a%xy", "/a\\b", "/a{b}", "/a[b]", "/a\0b", "/a\tb", "/a\rb", "/a\u007fb", "/a\u0080b", "/a\u00ffb", "9http://host/", "http:///path", "https://:80/", "http://user@host/", "https://user:pass@host/", "http://[:::]/", "http://host:bad/", "http://host/path#fragment" }) {
            request("GET", target, "HTTP/1.1", 400);
            request("GET", target, "HTTP/1.0", 400);
        }
    }

    @Test
    public void connectRequiresAHostAndExplicitValidPort() throws Throwable {
        for (String target : new String[] { "example.test:443", "127.0.0.1:80", "[2001:db8::1]:443", "[v1.example]:8080", "host:00080" }) {
            request("CONNECT", target, "HTTP/1.1", 0);
        }
        for (String target : new String[] { "/path", "*", "http://host:443/", "host", "host:", ":443", "host:+80", "host:65536", "host:0", "host:9999999999999999999999", "host:443/path", "host:443?x", "user@host:443", "[::1]", "::1:443" }) {
            request("CONNECT", target, "HTTP/1.1", 400);
        }
    }

    @Test
    public void onlyOptionsUsesTheAsteriskTarget() throws Throwable {
        request("OPTIONS", "*", "HTTP/1.1", 0);
        for (String method : new String[] { "GET", "POST", "options", "X-Custom" }) {
            request(method, "*", "HTTP/1.1", 400);
        }
    }
}
