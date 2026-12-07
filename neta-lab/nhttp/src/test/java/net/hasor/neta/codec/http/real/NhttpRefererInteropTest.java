/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.Request;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class NhttpRefererInteropTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(20)
    public void clientsSendTheDefaultOrConfiguredUserAgentAndOnlyAnExplicitFrom(boolean h2) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        HttpClientConfig legacyConfig = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name())).timeoutMillis(4000);
        try (Peer peer = new Peer(); HttpClient modern = HttpClient.newBuilder().versionPolicy(policy).callTimeout(4000).build(); NetaHttpClient legacy = new NetaHttpClient(legacyConfig)) {
            Request defaultAgent = peer.newRequest().build();
            String contact = "automation@example.test";
            Request customAgent = peer.newRequest().header("UsEr-AgEnT", "Fixture/1.0").header("FrOm", contact).build();
            Request omittedAgent = peer.newRequest().header(HttpHeaderNames.USER_AGENT, "").build();

            var response = modern.newCall(defaultAgent).execute();
            assertEquals(version, response.version());
            assertEquals("nhttp", response.header("X-Seen-User-Agent"));
            assertNull(response.header("X-Seen-From"));
            var customResponse = modern.newCall(customAgent).executeAsync().get(4, TimeUnit.SECONDS);
            assertEquals("Fixture/1.0", customResponse.header("X-Seen-User-Agent"));
            assertEquals(contact, customResponse.header("X-Seen-From"));
            var omittedResponse = modern.newCall(omittedAgent).execute();
            assertNull(omittedResponse.header("X-Seen-User-Agent"));
            assertNull(omittedResponse.header("X-Seen-From"));

            var legacyResponse = legacy.execute(defaultAgent);
            assertEquals(version, legacyResponse.version());
            assertEquals("nhttp", legacyResponse.header("X-Seen-User-Agent"));
            assertNull(legacyResponse.header("X-Seen-From"));
            var legacyCustom = legacy.executeAsync(customAgent).get(4, TimeUnit.SECONDS);
            assertEquals("Fixture/1.0", legacyCustom.header("X-Seen-User-Agent"));
            assertEquals(contact, legacyCustom.header("X-Seen-From"));
            var legacyOmitted = legacy.execute(omittedAgent);
            assertNull(legacyOmitted.header("X-Seen-User-Agent"));
            assertNull(legacyOmitted.header("X-Seen-From"));
            assertEquals(6, peer.requests.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(20)
    public void clientsRejectForbiddenRefererComponentsBeforeDispatch(boolean h2) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        HttpClientConfig legacyConfig = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name())).timeoutMillis(4000);
        try (Peer peer = new Peer(); HttpClient modern = HttpClient.newBuilder().versionPolicy(policy).callTimeout(4000).build(); NetaHttpClient legacy = new NetaHttpClient(legacyConfig)) {
            for (String invalid : List.of("http://example.test/before#private", "https://marker@example.test/before", "//marker@example.test/before", "/unescaped space", "/bad%G0", "/café", "?where=[x]", "1x:target", "http://example.test:nonnumeric/", "https:///p", "http:elsewhere", "https://[::ffff:192.168.001.1]/")) {
                Request request = peer.request(invalid);
                assertRefererFailure(assertThrows(IOException.class, () -> modern.newCall(request).execute()));
                assertRefererFailure(assertThrows(IOException.class, () -> legacy.execute(request)));
                assertRefererFailure(assertThrows(ExecutionException.class, () -> modern.newCall(request).executeAsync().get(4, TimeUnit.SECONDS)).getCause());
                assertRefererFailure(assertThrows(ExecutionException.class, () -> legacy.executeAsync(request).get(4, TimeUnit.SECONDS)).getCause());
                assertEquals(0, peer.requests.get(), "a rejected Referer must not reach the servlet");
            }

            List<String> validReferences = List.of("../before%23hash?q=@query%40value", "?source=http://example.test/@name", "about:blank", "foo:", "foo://", "../p:a,b", "http://[v1.a:b]:999999999999999999/before", "//%61.example.test/", "//[v1.a:b]/p");
            for (String valid : validReferences) {
                Request request = peer.request(valid);
                var response = modern.newCall(request).executeAsync().get(4, TimeUnit.SECONDS);
                assertEquals(version, response.version());
                assertEquals(200, response.statusCode());
                assertEquals(valid, response.bodyText());
                var legacyResponse = legacy.execute(request);
                assertEquals(version, legacyResponse.version());
                assertEquals(200, legacyResponse.statusCode());
                assertEquals(valid, legacyResponse.bodyText());
            }
            assertEquals(validReferences.size() * 2, peer.requests.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(20)
    public void clientsOmitSecureRefererOnCleartextHttp(boolean h2) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        HttpClientConfig legacyConfig = new HttpClientConfig().versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name())).timeoutMillis(4000);
        try (Peer peer = new Peer(); HttpClient modern = HttpClient.newBuilder().versionPolicy(policy).callTimeout(4000).build(); NetaHttpClient legacy = new NetaHttpClient(legacyConfig)) {
            for (String secure : List.of("https://example.test/before", "HtTpS://example.test/before?q=@query%23part")) {
                Request request = peer.newRequest().header("ReFeReR", secure).header("X-Control", "kept").build();
                var response = modern.newCall(request).execute();
                assertEquals(200, response.statusCode());
                assertEquals(version, response.version());
                assertEquals("false", response.header("X-Referer-Present"));
                assertEquals("kept", response.header("X-Control"));

                var legacyResponse = legacy.executeAsync(request).get(4, TimeUnit.SECONDS);
                assertEquals(200, legacyResponse.statusCode());
                assertEquals(version, legacyResponse.version());
                assertEquals("false", legacyResponse.header("X-Referer-Present"));
                assertEquals("kept", legacyResponse.header("X-Control"));
            }

            String relative = "?source=https://example.test/@name%23part";
            Request request = peer.request(relative);
            assertEquals(relative, modern.newCall(request).execute().bodyText());
            assertEquals(relative, legacy.execute(request).bodyText());
            assertEquals(6, peer.requests.get());
        }
    }

    @Test
    @Timeout(10)
    public void normalServerStillReceivesRefererFromWirePeers() throws Exception {
        try (Peer peer = new Peer()) {
            for (String referer : List.of("/before#fragment", "https://example.test/before")) {
                try (Socket socket = new Socket("127.0.0.1", peer.server.getLocalAddress().getPort())) {
                    socket.setSoTimeout(4000);
                    String request = "GET /referer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nReferer: " + referer + "\r\n\r\n";
                    socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                    String wire = new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
                    assertTrue(StringUtils.startsWith(wire, "HTTP/1.1 200"), wire);
                    assertTrue(StringUtils.endsWith(wire, "\r\n\r\n" + referer), wire);
                }
            }
            assertEquals(2, peer.requests.get());
        }
    }

    private static void assertRefererFailure(Throwable failure) {
        assertInstanceOf(IOException.class, failure);
        assertTrue(StringUtils.startsWith(failure.getMessage(), "Referer "), failure.toString());
    }

    private static final class Peer implements AutoCloseable {
        private final AtomicInteger  requests = new AtomicInteger();
        private final NetaHttpServer server;

        private Peer() throws Exception {
            this.server = new NetaHttpServer().http2(true).addServlet("/referer", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    Peer.this.requests.incrementAndGet();
                    String referer = request.getHeader("Referer");
                    response.setHeader("X-Referer-Present", Boolean.toString(referer != null));
                    String userAgent = request.getHeader(HttpHeaderNames.USER_AGENT);
                    if (userAgent != null) {
                        response.setHeader("X-Seen-User-Agent", userAgent);
                    }

                    String from = request.getHeader(HttpHeaderNames.FROM);
                    if (from != null) {
                        response.setHeader("X-Seen-From", from);
                    }

                    String control = request.getHeader("X-Control");
                    if (control != null) {
                        response.setHeader("X-Control", control);
                    }
                    response.write(StringUtils.defaultString(referer));
                }
            });
            try {
                this.server.start(new InetSocketAddress("127.0.0.1", 0));
            } catch (Exception failure) {
                this.server.stop();
                throw failure;
            }
        }

        private Request request(String referer) {
            return newRequest().header("ReFeReR", referer).build();
        }

        private Request.Builder newRequest() {
            String url = "http://127.0.0.1:" + this.server.getLocalAddress().getPort() + "/referer";
            return new Request.Builder().url(url);
        }

        @Override
        public void close() {
            this.server.stop();
        }
    }
}
