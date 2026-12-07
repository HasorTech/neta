/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.function.Release;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderFieldCleanupInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderFieldCleanupInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void clientHeaderCleanupFailureHttp10() throws Exception {
        verifyClientHeaderCleanupFailure(HttpVersion.HTTP_1_0);
    }

    @Test
    public void clientHeaderCleanupFailureHttp11() throws Exception {
        verifyClientHeaderCleanupFailure(HttpVersion.HTTP_1_1);
    }

    private void verifyClientHeaderCleanupFailure(HttpVersion version) throws Exception {
        for (boolean error : new boolean[] { false, true }) {
            try (HeaderReleaseProbe probe = new HeaderReleaseProbe(error); JettyServer server = new JettyServer()) {
                try (NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                    verifyHealthyExchange(client, version, server.connector.getLocalPort());
                    assertFalse(client.channel.isClose(), "warmup closed the tested connection");
                    DefaultLastHttpHeaders headers = probe.headers();
                    headers.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                    try {
                        client.channel.sendData(new Object[] { new DefaultHttpRequest(version, HttpMethod.POST, "/semantics"), headers, new DefaultLastHttpContent(probe.body.retain()) }).get(5, TimeUnit.SECONDS);
                    } catch (ExecutionException failure) {
                        assertFalse(hasTimeout(failure), "send only timed out: " + failure);
                    }
                    client.closed.get(5, TimeUnit.SECONDS);
                    server.closed.get(5, TimeUnit.SECONDS);
                }
                probe.assertReleased();
                try (NetaClient successor = new NetaClient(server.connector.getLocalPort())) {
                    verifyHealthyExchange(successor, version, server.connector.getLocalPort());
                }
            }
        }
    }

    private static void verifyHealthyExchange(NetaClient client, HttpVersion version, int port) throws Exception {
        FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/semantics", ascii("healthy"));
        request.addHeader(HttpHeaderNames.HOST, "localhost:" + port);
        request.addHeader(HttpHeaderNames.CONTENT_LENGTH, "7");
        request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
        client.channel.sendData(request).get(5, TimeUnit.SECONDS);
        FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
        assertNotNull(response, client.errors.toString());
        try {
            assertEquals(200, response.status().code());
            assertEquals("healthy", response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
        } finally {
            response.release();
        }
        assertTrue(client.errors.isEmpty(), client.errors.toString());
    }

    @Test
    public void serverHeaderCleanupFailureHttp10() throws Exception {
        verifyServerHeaderCleanupFailure(org.eclipse.jetty.http.HttpVersion.HTTP_1_0);
    }

    @Test
    public void serverHeaderCleanupFailureHttp11() throws Exception {
        verifyServerHeaderCleanupFailure(org.eclipse.jetty.http.HttpVersion.HTTP_1_1);
    }

    private void verifyServerHeaderCleanupFailure(org.eclipse.jetty.http.HttpVersion version) throws Exception {
        for (boolean error : new boolean[] { false, true }) {
            try (HeaderReleaseProbe probe = new HeaderReleaseProbe(error); NetaServer server = new NetaServer(probe)) {
                HttpClient client = jettyClient();
                try {
                    client.start();
                    ContentResponse warmup = client.newRequest(server.url("/plain")).version(version).timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(payload(), warmup.getContentAsString());
                    try {
                        ContentResponse response = client.newRequest(server.url("/header-release-failure")).version(version).timeout(5, TimeUnit.SECONDS).send();
                        assertEquals("release-body", response.getContentAsString());
                    } catch (ExecutionException failure) {
                        assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                    }
                    server.releaseClosed.get(5, TimeUnit.SECONDS);
                    probe.assertReleased();
                    ContentResponse successor = client.newRequest(server.url("/plain")).version(version).timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, successor.getStatus());
                    assertEquals(payload(), successor.getContentAsString());
                } finally {
                    client.stop();
                }
            }
        }
    }

    @Test
    public void clientFieldRemovalFailureHttp10() throws Exception {
        verifyClientFieldMutation(HttpVersion.HTTP_1_0, false);
    }

    @Test
    public void clientFieldCopyReentryHttp10() throws Exception {
        verifyClientFieldCopyReentry(HttpVersion.HTTP_1_0);
    }

    @Test
    public void clientFieldCopyReentryHttp11() throws Exception {
        verifyClientFieldCopyReentry(HttpVersion.HTTP_1_1);
    }

    private void verifyClientFieldCopyReentry(HttpVersion version) throws Exception {
        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
            verifyHealthyExchange(client, version, server.connector.getLocalPort());
            DefaultHttpHeaders source = new DefaultHttpHeaders();
            DefaultLastHttpHeaders target = new DefaultLastHttpHeaders();
            ByteBuf pin = ascii("X-Mutate");
            AtomicInteger releases = new AtomicInteger();
            class ReentrantName implements CharSequence, Release {
                @Override
                public int length() {
                    return 8;
                }

                @Override
                public char charAt(int index) {
                    return "X-Mutate".charAt(index);
                }

                @Override
                public CharSequence subSequence(int start, int end) {
                    return "X-Mutate".subSequence(start, end);
                }

                @Override
                public String toString() {
                    return "X-Mutate";
                }

                @Override
                public void release() {
                    releases.incrementAndGet();
                    pin.release();
                    source.clearHeader();
                    source.addHeader("X-Replacement", "replacement");
                }
            }
            source.addHeader(new ReentrantName(), "original");
            try {
                java.util.ConcurrentModificationException rejected = null;
                try {
                    target.appendHeaders(source);
                } catch (java.util.ConcurrentModificationException expected) {
                    rejected = expected;
                }
                target.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                target.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                target.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                target.addHeader("X-Keep", "stable");
                client.channel.sendData(new Object[] { new DefaultHttpRequest(version, HttpMethod.POST, "/header-mutation"), target, new DefaultLastHttpContent(ByteBuf.EMPTY) }).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "server=" + server.errors + " client=" + client.errors);
                try {
                    assertEquals(200, response.status().code());
                    assertEquals("absent", response.getString("X-Observed-Mutation"));
                    assertEquals("stable", response.getString("X-Observed-Keep"));
                    assertEquals(0, response.content().readableBytes());
                } finally {
                    response.release();
                }

                assertNotNull(rejected, "copy must report source retirement");
                assertEquals("replacement", source.getString("X-Replacement"));
                assertEquals(1, releases.get());
                assertEquals(0, pin.refCnt());
                verifyHealthyExchange(client, version, server.connector.getLocalPort());

                assertEquals(3, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
                assertTrue(client.errors.isEmpty(), client.errors.toString());
            } finally {
                client.channel.closeNow();
                target.release();
                source.release();
                if (pin.refCnt() > 0) {
                    pin.release(pin.refCnt());
                }
            }
        }
    }

    @Test
    public void clientFieldRemovalFailureHttp11() throws Exception {
        verifyClientFieldMutation(HttpVersion.HTTP_1_1, false);
    }

    @Test
    public void clientFieldReplacementFailureHttp10() throws Exception {
        verifyClientFieldMutation(HttpVersion.HTTP_1_0, true);
    }

    @Test
    public void clientFieldReplacementFailureHttp11() throws Exception {
        verifyClientFieldMutation(HttpVersion.HTTP_1_1, true);
    }

    private void verifyClientFieldMutation(HttpVersion version, boolean replace) throws Exception {
        for (boolean error : new boolean[] { false, true }) {
            try (HeaderReleaseProbe probe = new HeaderReleaseProbe(error); JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
                verifyHealthyExchange(client, version, server.connector.getLocalPort());
                DefaultLastHttpHeaders headers = probe.mutatedHeaders(replace);
                headers.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                client.channel.sendData(new Object[] { new DefaultHttpRequest(version, HttpMethod.POST, "/header-mutation"), headers, new DefaultLastHttpContent(probe.body.retain()) }).get(5, TimeUnit.SECONDS);
                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "server=" + server.errors + " client=" + client.errors);
                try {
                    assertEquals(200, response.status().code());
                    assertEquals(replace ? "changed" : "absent", response.getString("X-Observed-Mutation"));
                    assertEquals("stable", response.getString("X-Observed-Keep"));
                    assertEquals("release-body", response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    response.release();
                }
                verifyHealthyExchange(client, version, server.connector.getLocalPort());

                assertEquals(3, server.requests.get());
                assertFalse(client.channel.isClose());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
                assertTrue(waitUntil(() -> probe.body.refCnt() == 1, 5000));
                probe.assertReleased();
            }
        }
    }

    @Test
    public void serverFieldRemovalFailureHttp10() throws Exception {
        verifyServerFieldMutation(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, false);
    }

    @Test
    public void serverFieldRemovalFailureHttp11() throws Exception {
        verifyServerFieldMutation(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, false);
    }

    @Test
    public void serverFieldReplacementFailureHttp10() throws Exception {
        verifyServerFieldMutation(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, true);
    }

    @Test
    public void serverFieldReplacementFailureHttp11() throws Exception {
        verifyServerFieldMutation(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, true);
    }

    private void verifyServerFieldMutation(org.eclipse.jetty.http.HttpVersion version, boolean replace) throws Exception {
        for (boolean error : new boolean[] { false, true }) {
            try (HeaderReleaseProbe probe = new HeaderReleaseProbe(error); NetaServer server = new NetaServer(probe, replace)) {
                HttpClient client = jettyClient();
                try {
                    client.start();
                    ContentResponse warmup = client.newRequest(server.url("/plain")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(payload(), warmup.getContentAsString());
                    ContentResponse response = client.newRequest(server.url("/header-mutation")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, response.getStatus());
                    assertEquals(replace ? java.util.Collections.singletonList("changed") : java.util.Collections.emptyList(), response.getHeaders().getValuesList("X-Mutate"));
                    assertEquals("stable", response.getHeaders().get("X-Keep"));
                    assertEquals("release-body", response.getContentAsString());
                    ContentResponse successor = client.newRequest(server.url("/plain")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(payload(), successor.getContentAsString());
                    assertEquals(3, server.requests.get());
                    assertEquals(1, server.connections.get(), "mutation broke connection reuse");
                    assertTrue(server.errors.isEmpty(), server.errors.toString());
                    assertTrue(waitUntil(() -> probe.body.refCnt() == 1, 5000));
                    probe.assertReleased();
                } finally {
                    client.stop();
                }
            }
        }
    }
}
