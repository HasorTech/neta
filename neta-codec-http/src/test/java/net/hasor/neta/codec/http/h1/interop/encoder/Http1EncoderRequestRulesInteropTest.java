/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderRequestRulesInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderRequestRulesInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void rejectedNetaRequestClosesWithoutReachingJettyApplication() throws Exception {
        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/invalid", ascii("payload"));
            request.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, "7");
            request.addHeader("X-Probe", "safe\r\nX-Injected: yes");
            try {
                client.channel.sendData(request).get(5, TimeUnit.SECONDS);
            } catch (ExecutionException expected) {
                assertTrue(isProtocolError(expected), expected.toString());
            }
            client.closed.get(5, TimeUnit.SECONDS);

            assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), client.errors.toString());
            assertEquals(0, server.requests.get());
            assertTrue(client.responses.isEmpty());
        }
    }

    @Test
    public void invalidHostAndTraceContentNeverReachJettyOrTheFollowingRequest() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (String defect : new String[] { "missing", "duplicate", "syntax", "trace", "authority" }) {
                if (version == HttpVersion.HTTP_1_0 && StringUtils.equals(defect, "missing")) {
                    continue;
                }
                try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                    ByteBuf body = ascii("payload");
                    String target = StringUtils.equals(defect, "authority") ? "http://actual.test/semantics" : "/semantics";
                    FullHttpRequest request = new DefaultFullHttpRequest(version, StringUtils.equals(defect, "trace") ? HttpMethod.TRACE : HttpMethod.POST, target, body);
                    request.addHeader("Content-Length", "7");
                    if (!StringUtils.equals(defect, "missing")) {
                        request.addHeader("Host", StringUtils.equals(defect, "syntax") ? "a/b" : "localhost");
                    }
                    if (StringUtils.equals(defect, "duplicate")) {
                        request.addHeader("hOsT", "localhost");
                    }
                    FullHttpRequest next = new DefaultFullHttpRequest(version, HttpMethod.GET, "/sentinel");
                    next.addHeader("Host", "localhost");
                    try {
                        client.channel.sendData(new Object[] { request, next }).get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException expected) {
                        assertTrue(isProtocolError(expected), expected.toString());
                    }
                    client.closed.get(5, TimeUnit.SECONDS);
                    server.closed.get(5, TimeUnit.SECONDS);

                    assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), defect + ": " + client.errors);
                    assertEquals(0, body.refCnt());
                    assertEquals(0, server.requests.get());
                    assertTrue(server.errors.isEmpty(), server.errors.toString());
                    assertTrue(client.responses.isEmpty());
                }
            }
        }
    }

    @Test
    public void stagedHostFailureClosesBeforeJettyCanDispatchTheRequest() throws Exception {
        for (boolean duplicate : new boolean[] { false, true }) {
            try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                client.channel.sendData(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/semantics")).get(5, TimeUnit.SECONDS);
                if (duplicate) {
                    client.channel.sendData(new DefaultHttpHeaders().addHeader("Host", "localhost")).get(5, TimeUnit.SECONDS);
                }
                HttpHeaders last = new DefaultLastHttpHeaders();
                if (duplicate) {
                    last.addHeader("hOsT", "localhost");
                }
                try {
                    client.channel.sendData(last).get(5, TimeUnit.SECONDS);
                } catch (ExecutionException expected) {
                    assertTrue(isProtocolError(expected), expected.toString());
                }
                client.closed.get(5, TimeUnit.SECONDS);
                server.closed.get(5, TimeUnit.SECONDS);

                assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), client.errors.toString());
                assertEquals(0, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            }
        }
    }

    @Test
    public void traceCredentialsNeverReachJettyInFullOrStagedRequests() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (String name : new String[] { "Authorization", "pRoXy-AuThOrIzAtIoN", "cOoKiE" }) {
                for (boolean staged : new boolean[] { false, true }) {
                    try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                        HttpHeaders fields;
                        if (staged) {
                            client.channel.sendData(new DefaultHttpRequest(version, HttpMethod.TRACE, "/trace")).get(5, TimeUnit.SECONDS);
                            client.channel.sendData(new DefaultHttpHeaders().addHeader("Host", "localhost")).get(5, TimeUnit.SECONDS);
                            fields = new DefaultLastHttpHeaders();
                        } else {
                            fields = new DefaultFullHttpRequest(version, HttpMethod.TRACE, "/trace");
                            fields.addHeader("Host", "localhost");
                        }
                        fields.addHeader(name, "private-test-value");
                        try {
                            client.channel.sendData(fields).get(5, TimeUnit.SECONDS);
                        } catch (ExecutionException expected) {
                            assertTrue(isProtocolError(expected), expected.toString());
                        }
                        client.closed.get(5, TimeUnit.SECONDS);
                        server.closed.get(5, TimeUnit.SECONDS);

                        assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), client.errors.toString());
                        assertEquals(0, server.requests.get());
                        FullHttpResponse response;
                        while ((response = client.responses.poll()) != null) {
                            try {
                                assertEquals(400, response.status().code(), "only an incomplete-request error is allowed");
                            } finally {
                                response.release();
                            }
                        }
                        assertTrue(server.errors.isEmpty(), server.errors.toString());
                    }
                }
            }
        }
    }

    @Test
    public void optionsContentRequiresTypeAcrossNativeFullAndStagedRequests() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean staged : new boolean[] { false, true }) {
                try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                    for (HttpMethod method : new HttpMethod[] { HttpMethod.OPTIONS, HttpMethod.valueOf("options") }) {
                        FullHttpRequest request = new DefaultFullHttpRequest(version, method, "/semantics", ascii("typed"));
                        request.addHeader("Host", "localhost").addHeader("Content-Length", "5").addHeader("Connection", "keep-alive");
                        if (method == HttpMethod.OPTIONS) {
                            request.addHeader("Content-Type", "text/plain; charset=utf-8");
                        }
                        client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                        FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(response, server.errors + " / " + client.errors);
                        try {
                            assertEquals(200, response.status().code());
                            assertEquals(method.name(), response.getString("X-Method"));
                            assertEquals("typed", utf8(response.content()));
                        } finally {
                            response.release();
                        }
                    }
                    HttpObject invalid;
                    if (staged) {
                        client.channel.sendData(new DefaultHttpRequest(version, HttpMethod.OPTIONS, "/semantics")).get(5, TimeUnit.SECONDS);
                        invalid = new DefaultLastHttpHeaders().addHeader("Host", "localhost").addHeader("Content-Length", "1");
                    } else {
                        FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.OPTIONS, "/semantics", ascii("x"));
                        request.addHeader("Host", "localhost").addHeader("Content-Length", "1");
                        invalid = request;
                    }
                    try {
                        client.channel.sendData(invalid).get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException expected) {
                        assertTrue(isProtocolError(expected), expected.toString());
                    }
                    client.closed.get(5, TimeUnit.SECONDS);
                    server.closed.get(5, TimeUnit.SECONDS);

                    assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), client.errors.toString());
                    assertEquals(2, server.requests.get());
                    assertTrue(server.errors.isEmpty(), server.errors.toString());
                }
            }
        }
    }

    @Test
    public void jettyReadsEmptyTraceAndTheNextPostWithExactHostAndBody() throws Exception {
        try (JettyServer server = new JettyServer()) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                try (NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                    for (HttpMethod method : new HttpMethod[] { HttpMethod.TRACE, HttpMethod.POST }) {
                        String body = method == HttpMethod.TRACE ? "" : "next";
                        String host = "localhost:" + server.connector.getLocalPort();
                        FullHttpRequest request = new DefaultFullHttpRequest(version, method, "/semantics", StringUtils.isEmpty(body) ? ByteBuf.EMPTY : ascii(body));
                        request.addHeader("Host", host);
                        request.addHeader("Connection", "keep-alive");
                        request.addHeader("Content-Length", Integer.toString(body.length()));
                        client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                        FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(response, server.errors + " / " + client.errors);
                        try {
                            assertEquals(200, response.status().code());
                            assertEquals(method.name(), response.getString("X-Method"));
                            assertEquals(host, response.getString("X-Host"));
                            assertEquals(version.text(), response.getString("X-Request-Version"));
                            assertEquals(body, response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                        } finally {
                            response.release();
                        }
                    }
                    assertTrue(client.errors.isEmpty(), client.errors.toString());
                }
            }
            assertEquals(4, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }
}
