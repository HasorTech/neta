/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.http.HttpFields;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderMetadataInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderMetadataInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void jettyReceivesLongRequestLinesFieldsAndTrailersFromNeta() throws Exception {
        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
            for (int index = 0; index < 3; index++) {
                boolean trailers = index == 2;
                HttpVersion version = index == 0 ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
                String method = index == 1 ? "X".repeat(2300) : "POST";
                String target = index == 1 ? "/" + "p".repeat(2000) + "?escaped=%2F" : trailers ? "/trailers" : "/plain";
                FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.valueOf(method), target, ascii(payload()));
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                request.addHeader("X-Probe", fieldValue(false));
                request.addHeader("X-Case", Integer.toString(index));
                if (trailers) {
                    request.trailingHeaders().addHeader("X-End", trailerValue(false));
                } else {
                    request.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload().length()));
                }
                client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "server=" + server.errors + " client=" + client.errors);
                try {
                    assertEquals(200, response.status().code(), server.errors.toString());
                    assertEquals(payload(), response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    response.release();
                }
            }
            assertEquals(3, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
            assertTrue(client.errors.isEmpty(), client.errors.toString());
        }
    }

    @Test
    public void jettyReceivesLongResponseReasonsFieldsAndTrailersFromNeta() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                String[] paths = { "/plain", "/trailers", "/plain" };
                for (int index = 0; index < paths.length; index++) {
                    String path = paths[index];
                    org.eclipse.jetty.http.HttpVersion version = index == 0 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1;
                    AtomicReference<HttpFields> trailers = new AtomicReference<>();
                    ContentResponse response = client.newRequest(server.url(path)).version(version).timeout(5, TimeUnit.SECONDS).onResponseSuccess(r -> trailers.set(((org.eclipse.jetty.client.HttpResponse) r).getTrailers())).send();
                    assertEquals(200, response.getStatus(), server.errors.toString());
                    assertEquals(version, response.getVersion());
                    assertEquals(reason(false), response.getReason());
                    assertEquals(fieldValue(false), response.getHeaders().get("X-Probe"));
                    assertEquals(payload(), response.getContentAsString());
                    assertNull(response.getHeaders().get("X-End"));
                    if (StringUtils.equals(path, "/trailers")) {
                        assertNotNull(trailers.get());
                        assertEquals(trailerValue(false), trailers.get().get("X-End"));
                    }
                }

                assertEquals(3, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void jettyReceivesMutatedAndAbsentReasonsForFullAndStagedResponses() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                int count = 0;
                for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                    for (String form : new String[] { "full", "staged" }) {
                        for (String kind : new String[] { "typed", "raw", "empty" }) {
                            ContentResponse response = client.newRequest(server.url("/model/" + form + "/" + kind)).version(version).timeout(5, TimeUnit.SECONDS).send();
                            assertEquals(471, response.getStatus(), server.errors.toString());
                            assertEquals(version, response.getVersion());
                            // Jetty represents an omitted phrase as null, not the default phrase.
                            assertEquals(StringUtils.equals(kind, "empty") ? null : "Changed \u0080\u00ff", response.getReason());
                            assertEquals(payload(), response.getContentAsString());
                            count++;
                        }
                    }
                }

                assertEquals(count, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void jettyReceivesStatusLinesBuiltFromOffsetOpaqueBuffers() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                    for (String form : new String[] { "full", "staged" }) {
                        ContentResponse response = client.newRequest(server.url("/model/" + form + "/bytes")).version(version).timeout(5, TimeUnit.SECONDS).send();
                        assertEquals(471, response.getStatus(), server.errors.toString());
                        assertEquals(version, response.getVersion());
                        assertEquals("Borrowed \u0080\u00ff", response.getReason());
                        assertEquals(payload(), response.getContentAsString());
                    }
                }

                assertEquals(4, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void jettyCannotAcceptInvalidReasonMutationsAsSuccessfulResponses() throws Exception {
        HttpClient client = jettyClient();
        try {
            client.start();
            for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                for (String form : new String[] { "full", "staged" }) {
                    try (NetaServer server = new NetaServer()) {
                        Exception failure = null;
                        try {
                            client.newRequest(server.url("/model/" + form + "/invalid")).version(version).timeout(5, TimeUnit.SECONDS).send();
                        } catch (Exception e) {
                            failure = e;
                        }

                        assertNotNull(failure, "invalid reason was replaced by a cached valid phrase");
                        assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                        assertTrue(server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), server.errors.toString());
                        assertEquals(1, server.requests.get());
                    }
                }
            }
        } finally {
            client.stop();
        }
    }

    @Test
    public void okHttpReceivesLongAsciiResponseMetadataAndTrailersFromNeta() throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (this.tls != null) {
            builder.sslSocketFactory(this.tls.clientContext.getSocketFactory(), this.tls.trustManager);
        }
        OkHttpClient client = builder.build();
        try (NetaServer server = new NetaServer()) {
            try {
                for (String path : new String[] { "/ascii/plain", "/ascii/trailers", "/ascii/plain" }) {
                    try (Response response = client.newCall(new Request.Builder().url(server.url(path)).build()).execute()) {
                        assertEquals(200, response.code(), server.errors.toString());
                        assertEquals(reason(true), response.message());
                        assertEquals(fieldValue(true), response.header("X-Probe"));
                        assertEquals(payload(), response.body().string());
                        assertNull(response.header("X-End"));
                        if (path.endsWith("/trailers")) {
                            assertEquals(trailerValue(true), response.trailers().get("X-End"));
                        }
                        assertEquals(this.tls != null, response.handshake() != null);
                    }
                }
                assertEquals(3, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    @Test
    public void jettyReceivesMatchingAbsoluteTargetAndHostWithoutRewriting() throws Exception {
        try (JettyServer server = new JettyServer()) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                try (NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                    String host = "localhost:" + server.connector.getLocalPort();
                    String target = "http://" + host + "/semantics?x=%2F";

                    for (boolean full : new boolean[] { false, true }) {
                        if (full) {
                            FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.GET, target);
                            request.addHeader("Host", host);
                            request.addHeader("Connection", "keep-alive");
                            client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                        } else {
                            client.channel.sendData(new DefaultHttpRequest(version, HttpMethod.GET, target)).get(5, TimeUnit.SECONDS);
                            client.channel.sendData(new DefaultLastHttpHeaders().addHeader("Host", host).addHeader("Connection", "keep-alive")).get(5, TimeUnit.SECONDS);
                            client.channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY)).get(5, TimeUnit.SECONDS);
                        }
                        FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                        assertNotNull(response, server.errors + " / " + client.errors);
                        try {
                            assertEquals(200, response.status().code());
                            assertEquals(host, response.getString("X-Host"));
                            assertEquals(target, response.getString("X-Request-Target"));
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
