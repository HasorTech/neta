/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderBodyFramingInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderBodyFramingInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void rejectedNetaResponseCannotBecomeASuccessfulJettyResponse() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                Exception failure = null;
                try {
                    client.newRequest(server.url("/invalid")).timeout(5, TimeUnit.SECONDS).send();
                } catch (Exception e) {
                    failure = e;
                }

                assertNotNull(failure, "invalid response was accepted");
                assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                assertTrue(server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), server.errors.toString());
                assertEquals(1, server.requests.get());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void jettyReadsStagedNetaRequestsWithExactBoundaries() throws Exception {
        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
            for (boolean chunked : new boolean[] { false, true, false }) {
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                headers.addHeader("X-Case", chunked ? "2" : "0");
                headers.addHeader("X-Probe", fieldValue(false));
                headers.addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : Integer.toString(payload().length()));
                client.channel.sendData(new Object[] { new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, chunked ? "/trailers" : "/plain"), headers, new DefaultHttpContent(ascii(payload().substring(0, 3))) }).get(5, TimeUnit.SECONDS);
                if (chunked) {
                    client.channel.sendData(new Object[] { new DefaultHttpContent(ascii(payload().substring(3))), new DefaultTrailerHttpHeaders().addHeader("X-End", trailerValue(false)), new DefaultLastHttpContent(null) }).get(5, TimeUnit.SECONDS);
                } else {
                    client.channel.sendData(new DefaultLastHttpContent(ascii(payload().substring(3)))).get(5, TimeUnit.SECONDS);
                }
                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, server.errors + " / " + client.errors);
                try {
                    assertEquals(200, response.status().code());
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
    public void invalidFullNetaLengthsNeverReachJettyOrPublishTheFollowingRequest() throws Exception {
        for (int delta : new int[] { -1, 1 }) {
            try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                FullHttpRequest bad = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/invalid", ascii(payload()));
                bad.addHeader(HttpHeaderNames.HOST, "localhost");
                bad.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload().length() + delta));
                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/sentinel", null);
                next.addHeader(HttpHeaderNames.HOST, "localhost");
                try {
                    client.channel.sendData(new Object[] { bad, next }).get(5, TimeUnit.SECONDS);
                } catch (ExecutionException expected) {
                    assertTrue(isProtocolError(expected), expected.toString());
                }
                client.closed.get(5, TimeUnit.SECONDS);

                assertTrue(client.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), client.errors.toString());
                assertEquals(0, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
                assertTrue(client.responses.isEmpty());
            }
        }
    }

    @Test
    public void jettyReadsStagedNetaResponsesAndRejectsUnderOrOverruns() throws Exception {
        HttpClient client = jettyClient();
        try (NetaServer server = new NetaServer()) {
            try {
                client.start();
                for (String path : new String[] { "/staged/fixed", "/staged/chunked", "/staged/fixed" }) {
                    ContentResponse response = client.newRequest(server.url(path)).timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, response.getStatus());
                    assertEquals(payload(), response.getContentAsString());
                }
                assertEquals(1, server.connections.get(), "valid messages did not reuse one connection");
                for (String path : new String[] { "/staged/short", "/staged/long" }) {
                    Exception failure = null;
                    try {
                        client.newRequest(server.url(path)).timeout(5, TimeUnit.SECONDS).send();
                    } catch (Exception e) {
                        failure = e;
                    }

                    assertNotNull(failure, path + " was accepted");
                    assertFalse(hasTimeout(failure), path + " only timed out: " + failure);
                }

                assertEquals(5, server.requests.get());
                assertTrue(server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), server.errors.toString());
            } finally {
                client.stop();
            }
        }
    }

    @Test
    public void okHttpReadsStagedNetaResponsesAndRejectsUnderOrOverruns() throws Exception {
        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (tls != null) {
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager);
        }
        OkHttpClient client = builder.build();
        try (NetaServer server = new NetaServer()) {
            try {
                for (String path : new String[] { "/staged/fixed", "/staged/chunked", "/staged/fixed" }) {
                    try (Response response = client.newCall(new Request.Builder().url(server.url(path)).build()).execute()) {
                        assertEquals(200, response.code());
                        assertEquals(payload(), response.body().string());
                        assertEquals(tls != null, response.handshake() != null);
                    }
                }
                assertEquals(1, server.connections.get(), "valid messages did not reuse one connection");
                for (String path : new String[] { "/staged/short", "/staged/long" }) {
                    IOException failure = null;
                    try (Response response = client.newCall(new Request.Builder().url(server.url(path)).build()).execute()) {
                        response.body().string();
                    } catch (IOException e) {
                        failure = e;
                    }

                    assertNotNull(failure, path + " was accepted");
                    assertFalse(hasTimeout(failure), path + " only timed out: " + failure);
                }

                assertEquals(5, server.requests.get());
                assertTrue(server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), server.errors.toString());
            } finally {
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
            }
        }
    }

    @Test
    public void jettyReadsEmptyResetContentAndTheFollowingResponse() throws Exception {
        HttpClient client = jettyClient();
        try {
            client.start();
            for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                for (String form : new String[] { "full", "staged" }) {
                    for (String framing : new String[] { "length", "chunked", "close" }) {
                        if (version == org.eclipse.jetty.http.HttpVersion.HTTP_1_0 && StringUtils.equals(framing, "chunked")) {
                            continue;
                        }
                        try (NetaServer server = new NetaServer()) {
                            ContentResponse response = client.newRequest(server.url("/reset-content/" + form + "/" + framing)).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                            assertEquals(205, response.getStatus());
                            assertEquals(version, response.getVersion());
                            assertEquals(0, response.getContent().length);
                            ContentResponse next = client.newRequest(server.url("/plain")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                            assertEquals(200, next.getStatus());
                            assertEquals(payload(), next.getContentAsString());
                            assertEquals(2, server.requests.get());
                            assertEquals(StringUtils.equals(framing, "close") ? 2 : 1, server.connections.get());
                            assertTrue(server.errors.isEmpty(), server.errors.toString());
                        }
                    }
                }
            }
        } finally {
            client.stop();
        }
    }

    @Test
    public void resetContentRejectionNeverPublishesNonemptyContentToJetty() throws Exception {
        HttpClient client = jettyClient();
        try {
            client.start();
            for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                for (String form : new String[] { "full", "staged" }) {
                    for (String framing : new String[] { "bad-length", "bad-close", "bad-chunked" }) {
                        if (version == org.eclipse.jetty.http.HttpVersion.HTTP_1_0 && StringUtils.equals(framing, "bad-chunked")) {
                            continue;
                        }
                        try (NetaServer server = new NetaServer()) {
                            Exception failure = null;
                            ContentResponse response = null;

                            try {
                                response = client.newRequest(server.url("/reset-content/" + form + "/" + framing)).version(version).timeout(5, TimeUnit.SECONDS).send();
                            } catch (Exception e) {
                                failure = e;
                            }
                            if (response != null) {
                                // Once close-delimited headers are sent, EOF can represent a valid empty 205.
                                assertEquals("staged", form);
                                assertEquals("bad-close", framing);
                                assertEquals(205, response.getStatus());
                                assertEquals(0, response.getContent().length);
                            } else {
                                assertNotNull(failure);
                                assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                            }

                            assertTrue(waitUntil(() -> server.errors.stream().anyMatch(Http1EncoderInteropTestSupport::isProtocolError), 5000), server.errors.toString());
                            assertEquals(1, server.requests.get());
                        }
                    }
                }
            }
        } finally {
            client.stop();
        }
    }
}
