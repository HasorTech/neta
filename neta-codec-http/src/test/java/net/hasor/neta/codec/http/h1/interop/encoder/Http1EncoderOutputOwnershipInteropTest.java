/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.encoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.SoUnfinishedSndException;
import net.hasor.neta.codec.http.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1EncoderOutputOwnershipInteropTest extends Http1EncoderInteropTestSupport {
    public Http1EncoderOutputOwnershipInteropTest(boolean secure, boolean oneSlot) throws Exception {
        super(secure, oneSlot);
    }

    @Test
    public void clientOutputReleaseCanCloseHttp10() throws Exception {
        verifyClientOutputRelease(HttpVersion.HTTP_1_0, true);
    }

    @Test
    public void clientOutputReleaseCanCloseHttp11() throws Exception {
        verifyClientOutputRelease(HttpVersion.HTTP_1_1, true);
    }

    @Test
    public void clientOutputReleaseReturnsHttp10() throws Exception {
        verifyClientOutputRelease(HttpVersion.HTTP_1_0, false);
    }

    @Test
    public void clientOutputReleaseReturnsHttp11() throws Exception {
        verifyClientOutputRelease(HttpVersion.HTTP_1_1, false);
    }

    @Test
    public void serverOutputReleaseCanCloseHttp10() throws Exception {
        verifyServerOutputRelease(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, true);
    }

    @Test
    public void serverOutputReleaseCanCloseHttp11() throws Exception {
        verifyServerOutputRelease(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, true);
    }

    @Test
    public void serverOutputReleaseReturnsHttp10() throws Exception {
        verifyServerOutputRelease(org.eclipse.jetty.http.HttpVersion.HTTP_1_0, false);
    }

    @Test
    public void serverOutputReleaseReturnsHttp11() throws Exception {
        verifyServerOutputRelease(org.eclipse.jetty.http.HttpVersion.HTTP_1_1, false);
    }

    private void verifyClientOutputRelease(HttpVersion version, boolean closeFromRelease) throws Exception {
        String payload = "release-callback-body";
        ByteBuf pin = ascii(payload);
        AtomicInteger releases = new AtomicInteger();
        FullHttpRequest counted = null;
        Throwable sendFailure = null;

        try (JettyServer server = new JettyServer(); NetaClient client = new NetaClient(server.connector.getLocalPort())) {
            for (int index = 0; index < 3; index++) {
                FullHttpRequest request;
                if (index == 1) {
                    request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/semantics", pin.retain()) {
                        @Override
                        public void release() {
                            // Count duplicate cleanup without allowing a second native-buffer release.
                            if (releases.incrementAndGet() == 1) {
                                super.release();
                                if (closeFromRelease) {
                                    client.channel.closeNow();
                                }
                            }
                        }
                    };
                    counted = request;
                } else {
                    request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/semantics", ascii(payload));
                }
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + server.connector.getLocalPort());
                request.addHeader(HttpHeaderNames.CONNECTION, "keep-alive");
                request.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(payload.length()));
                try {
                    client.channel.sendData(request).get(5, TimeUnit.SECONDS);
                } catch (ExecutionException failure) {
                    if (!closeFromRelease || index != 1 || !client.channel.isClose()) {
                        throw failure;
                    }
                    sendFailure = failure.getCause();
                }
                if (index == 1 && closeFromRelease) {
                    client.closed.get(5, TimeUnit.SECONDS);
                    server.closed.get(5, TimeUnit.SECONDS);
                    break;
                }

                FullHttpResponse response = client.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, "server=" + server.errors + " client=" + client.errors);
                try {
                    assertEquals(200, response.status().code());
                    assertEquals(version.text(), response.getString("X-Request-Version"));
                    assertEquals(payload, response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    response.release();
                }
                assertFalse(client.channel.isClose(), "keep-alive exchange closed prematurely");
            }
            assertEquals(1, releases.get(), "client errors=" + client.errors);
            assertTrue(sendFailure == null || sendFailure.getClass() == SoCloseException.class, "unexpected send failure: " + sendFailure);
            assertTrue(waitUntil(() -> pin.refCnt() == 1, 5000), "output still owns the application-pinned body");
            assertTrue(client.errors.isEmpty(), client.errors.toString());
            if (!closeFromRelease) {
                assertEquals(3, server.requests.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            }
        } finally {
            if (counted != null && releases.get() == 0) {
                counted.release();
            }
            pin.release();
        }
    }

    private void verifyServerOutputRelease(org.eclipse.jetty.http.HttpVersion version, boolean closeFromRelease) throws Exception {
        ByteBuf pin = ascii("release-callback-body");
        HttpClient client = jettyClient();

        try (NetaServer server = new NetaServer(pin, closeFromRelease)) {
            try {
                client.start();
                ContentResponse warmup = client.newRequest(server.url("/plain")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                assertEquals(200, warmup.getStatus());
                assertEquals(payload(), warmup.getContentAsString());
                ContentResponse response = null;
                try {
                    response = client.newRequest(server.url("/release-callback")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                } catch (ExecutionException failure) {
                    if (!closeFromRelease) {
                        throw failure;
                    }
                    assertFalse(hasTimeout(failure), "peer only timed out: " + failure);
                }
                if (closeFromRelease) {
                    server.releaseClosed.get(5, TimeUnit.SECONDS);
                } else {
                    assertNotNull(response);
                    assertEquals(version, response.getVersion());
                    assertEquals(200, response.getStatus());
                    assertEquals("release-callback-body", response.getContentAsString());
                    ContentResponse successor = client.newRequest(server.url("/plain")).version(version).header("Connection", "keep-alive").timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, successor.getStatus());
                    assertEquals(payload(), successor.getContentAsString());
                    assertEquals(3, server.requests.get());
                    assertEquals(1, server.connections.get(), "successor did not reuse the connection");
                }

                assertEquals(1, server.releasedOutputs.get(), "server errors=" + server.errors);
                assertTrue(waitUntil(() -> pin.refCnt() == 1, 5000), "output still owns the application-pinned body");
                assertTrue(server.errors.stream().allMatch(error -> closeFromRelease && (error.getClass() == SoCloseException.class
                        || error.getClass() == SoUnfinishedSndException.class)), server.errors.toString());
            } finally {
                client.stop();
            }
        } finally {
            pin.release();
        }
    }
}
