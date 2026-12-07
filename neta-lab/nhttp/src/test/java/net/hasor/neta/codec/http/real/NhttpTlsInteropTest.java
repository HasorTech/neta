/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.real;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.*;
import javax.servlet.MultipartConfigElement;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.Part;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.client.Call;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.HttpUrl;
import net.hasor.nhttp.request.MultipartBody;
import net.hasor.nhttp.request.Request;
import okhttp3.Headers;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.Header;
import okhttp3.internal.http2.Http2Connection;
import okhttp3.internal.http2.Http2Stream;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.http2.server.HTTP2ServerConnectionFactory;
import org.eclipse.jetty.http2.server.HttpTransportOverHTTP2;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.FutureCallback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class NhttpTlsInteropTest {
    private static SSLContext serverTls;
    private static SSLContext clientTls;

    @BeforeAll
    public static void loadPinnedCertificate() throws Exception {
        X509Certificate[] chain;
        PrivateKey key;
        try (InputStream cert = NhttpTlsInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = NhttpTlsInteropTest.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            chain = new X509Certificate[] { (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(cert) };
            String text = new String(pem.readAllBytes(), StandardCharsets.US_ASCII);
            String body = text.replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "");
            key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(body)));
        }
        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", key, password, chain);
        KeyManagerFactory km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        km.init(keys, password);
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", chain[0]);
        TrustManagerFactory tm = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tm.init(trust);
        serverTls = SSLContext.getInstance("TLS");
        serverTls.init(km.getKeyManagers(), tm.getTrustManagers(), null);
        clientTls = SSLContext.getInstance("TLS");
        clientTls.init(null, tm.getTrustManagers(), null);
    }

    @ParameterizedTest
    @CsvSource({ "TCP,MODERN,HTTP_2", "TCP,LEGACY_SYNC,HTTP_2", "TCP,LEGACY_ASYNC,HTTP_2", "TLSv1.2,MODERN,HTTP_2", "TLSv1.2,LEGACY_SYNC,HTTP_2", "TLSv1.2,LEGACY_ASYNC,HTTP_2", "TLSv1.3,MODERN,HTTP_2", "TLSv1.3,LEGACY_SYNC,HTTP_2", "TLSv1.3,LEGACY_ASYNC,HTTP_2", "TLSv1.2,MODERN,AUTO", "TLSv1.2,LEGACY_SYNC,AUTO", "TLSv1.2,LEGACY_ASYNC,AUTO", "TLSv1.3,MODERN,AUTO", "TLSv1.3,LEGACY_SYNC,AUTO", "TLSv1.3,LEGACY_ASYNC,AUTO" })
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sameOriginHttp2CallsReuseConnection(String transport, ReuseClient mode, HttpVersionPolicy policy) throws Exception {
        ReuseHandler handler = new ReuseHandler();
        try (JettyPeer peer = new JettyPeer(true, true, transport, handler)) {
            if (mode == ReuseClient.MODERN) {
                try (HttpClient client = client(policy, 5000, 4)) {
                    verifyHttp2ConnectionReuse(peer, handler, request -> {
                        Response response = client.newCall(request).executeAsync().get(5, TimeUnit.SECONDS);
                        assertEquals(200, response.statusCode());
                        assertEquals(HttpVersion.HTTP_2_0, response.version());
                        return response.bodyText();
                    });
                }
            } else {
                var legacyPolicy = net.hasor.neta.http.client.HttpVersionPolicy.valueOf(policy.name());
                try (net.hasor.neta.http.client.NetaHttpClient client = legacyClient(legacyPolicy, transport, 8000)) {
                    verifyHttp2ConnectionReuse(peer, handler, request -> {
                        var response = mode == ReuseClient.LEGACY_SYNC ? client.execute(request) : client.executeAsync(request).get(5, TimeUnit.SECONDS);
                        assertEquals(200, response.statusCode());
                        assertEquals(HttpVersion.HTTP_2_0, response.version());
                        return response.bodyText();
                    });
                }
            }
        }
    }

    private static void verifyHttp2ConnectionReuse(JettyPeer peer, ReuseHandler handler, ReuseCall call) throws Exception {
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            var get = workers.submit(() -> call.send(request(peer.url("/get"))));
            Request upload = Request.of(peer.url("/post"), builder -> builder.post(ContentBody.text("upload")));
            var post = workers.submit(() -> call.send(upload));

            ObservedStream first = handler.nextRequest();
            ObservedStream second = handler.nextRequest();
            assertFalse(get.isDone());
            assertFalse(post.isDone());
            assertEquals(Set.of("/get", "/post"), Set.of(first.path, second.path));
            for (ObservedStream observed : List.of(first, second)) {
                boolean postRequest = StringUtils.equals("/post", observed.path);
                assertEquals(postRequest ? "POST" : "GET", observed.method);
                assertEquals(postRequest ? "upload" : "", observed.body);
            }

            handler.respond.countDown();
            assertEquals("/get", get.get(5, TimeUnit.SECONDS));
            assertEquals("/post", post.get(5, TimeUnit.SECONDS));
            assertEquals("/after", call.send(request(peer.url("/after"))));
            ObservedStream after = handler.nextRequest();
            assertEquals("/after", after.path);
            assertEquals("GET", after.method);
            assertEquals("", after.body);
            assertAll("HTTP/2 connection reuse", () -> assertSame(first.session, second.session, "concurrent requests must share one TCP connection"), () -> assertSame(first.session, after.session, "the subsequent request must reuse the TCP connection"), () -> assertNotEquals(first.streamId, second.streamId, "concurrent stream IDs must differ"), () -> assertTrue(after.streamId > Math.max(first.streamId, second.streamId), "the subsequent request must open a new stream"), () -> assertEquals(1, (first.streamId & second.streamId & after.streamId & 1), "client stream IDs must be odd"));

            // The loopback listener and TLS certificate cover both URI hosts.
            String alias = StringUtils.replace(peer.url("/other-origin"), "://127.0.0.1:", "://localhost:");
            assertEquals("/other-origin", call.send(request(alias)));
            ObservedStream otherOrigin = handler.nextRequest();
            assertNotSame(first.session, otherOrigin.session, "a different URI origin must get its own connection");
            if (peer.secure) {
                assertEquals(List.of(new SNIHostName("localhost")), requestedServerNames(otherOrigin));
                assertTrue(requestedServerNames(first).isEmpty(), "the IP literal must not appear as a DNS server name");
            }

            assertEquals("/original-origin", call.send(request(peer.url("/original-origin"))));
            ObservedStream originalOrigin = handler.nextRequest();
            assertSame(first.session, originalOrigin.session, "the original origin still reuses its connection");
        } finally {
            handler.respond.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS), "request workers did not terminate");
        }
    }

    private static List<SNIServerName> requestedServerNames(ObservedStream observed) {
        HTTP2Session session = assertInstanceOf(HTTP2Session.class, observed.session);
        SslConnection.DecryptedEndPoint endpoint = assertInstanceOf(SslConnection.DecryptedEndPoint.class, session.getEndPoint());
        ExtendedSSLSession tls = assertInstanceOf(ExtendedSSLSession.class, endpoint.getSslConnection().getSSLEngine().getSession());
        return tls.getRequestedServerNames();
    }

    @ParameterizedTest(name = "{0}, {1}, h2={2}")
    @CsvSource({ "TLSv1.2,MODERN,false", "TLSv1.2,LEGACY_SYNC,false", "TLSv1.2,LEGACY_ASYNC,false", "TLSv1.2,MODERN,true", "TLSv1.2,LEGACY_SYNC,true", "TLSv1.2,LEGACY_ASYNC,true", "TLSv1.3,MODERN,false", "TLSv1.3,LEGACY_SYNC,false", "TLSv1.3,LEGACY_ASYNC,false", "TLSv1.3,MODERN,true", "TLSv1.3,LEGACY_SYNC,true", "TLSv1.3,LEGACY_ASYNC,true" })
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anExpectationRetryReplaysPreparedBytesOverTls(String tls, ReuseClient entry, boolean h2) throws Exception {
        byte[] payload = new byte[ContentBody.DEFAULT_STREAM_CHUNK_SIZE * 2 + 29];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31);
        }

        AtomicInteger readBytes = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        InputStream stream = new FilterInputStream(new ByteArrayInputStream(payload)) {
            @Override
            public int read(byte[] buffer, int offset, int length) throws IOException {
                assertEquals(0, closes.get(), "the caller's stream is single use");
                int count = super.read(buffer, offset, length);
                if (count > 0) {
                    readBytes.addAndGet(count);
                }
                return count;
            }

            @Override
            public void close() throws IOException {
                closes.incrementAndGet();
                super.close();
            }
        };

        String expect = "100-CoNtInUe";
        String success = "stored after the expectation retry";
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        AtomicInteger attempts = new AtomicInteger();
        AbstractHandler handler = new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                int attempt = attempts.incrementAndGet();
                assertTrue(attempt <= 2, "unexpected additional request");
                assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                assertEquals("PUT", request.getMethod());
                assertEquals("/expectation", target);
                assertEquals("variant=a%2Fb", request.getQueryString());
                assertEquals("original", request.getHeader("X-Upload"));
                assertEquals(attempt == 1 ? expect : null, request.getHeader("Expect"));
                assertArrayEquals(payload, request.getInputStream().readAllBytes());

                byte[] content = (attempt == 1 ? "Expectation is unavailable.\n".repeat(1024) : success).getBytes(StandardCharsets.US_ASCII);
                response.setStatus(attempt == 1 ? 417 : 200);
                response.setContentLength(content.length);
                response.getOutputStream().write(content);
                base.setHandled(true);
            }
        };

        try (JettyPeer peer = new JettyPeer(h2, true, tls, handler)) {
            Request request = new Request.Builder().url(peer.url("/expectation?variant=a%2Fb")).header("Expect", expect).header("X-Upload", "original").put(ContentBody.stream(stream, payload.length)).build();
            if (entry == ReuseClient.MODERN) {
                HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
                try (HttpClient client = client(policy, 5000, 1)) {
                    assertResponse(client.newCall(request).execute(), version, success);
                }
            } else {
                try (var client = legacyClient(h2, tls, 5000)) {
                    var response = entry == ReuseClient.LEGACY_SYNC ? client.execute(request) : client.executeAsync(request).get(5, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals(version, response.version());
                    assertEquals(success, response.bodyText());
                }
            }

            assertEquals(2, attempts.get());
            assertEquals(payload.length, readBytes.get());
            assertEquals(1, closes.get());
            assertEquals(tls, peer.negotiatedTls.get(5, TimeUnit.SECONDS));
            assertEquals(h2 ? "h2" : "http/1.1", peer.negotiatedAlpn.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp11Tcp() throws Exception {
        cancellationDuringBodyPreparation(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp2Tcp() throws Exception {
        cancellationDuringBodyPreparation(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp11Tls12() throws Exception {
        cancellationDuringBodyPreparation(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp2Tls12() throws Exception {
        cancellationDuringBodyPreparation(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp11Tls13() throws Exception {
        cancellationDuringBodyPreparation(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringBodyPreparationReleasesHttp2Tls13() throws Exception {
        cancellationDuringBodyPreparation(true, "TLSv1.3");
    }

    private void cancellationDuringBodyPreparation(boolean h2, String transport) throws Exception {
        AtomicReference<Call> call = new AtomicReference<>();
        AtomicReference<ByteBuf> observed = new AtomicReference<>();
        CountDownLatch callPublished = new CountDownLatch(1);

        try {
            try (JettyPeer server = new JettyPeer(h2, true, transport); HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 4000, 1)) {
                ContentBody body = new ContentBody() {
                    @Override
                    protected net.hasor.nhttp.request.PreparedBody doPrepare() throws IOException {
                        try {
                            assertTrue(callPublished.await(5, TimeUnit.SECONDS), "call Future published");
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IOException(interrupted);
                        }
                        ByteBuf content = ByteBufAllocator.DEFAULT.buffer(7);
                        content.writeBytes("payload".getBytes(StandardCharsets.US_ASCII));
                        observed.set(content.retain());
                        assertTrue(call.get().cancel(), "cancel from body preparation");
                        return net.hasor.nhttp.request.PreparedBody.single(content, "text/plain", 7L);
                    }
                };
                call.set(client.newCall(new Request.Builder().url(server.url("/must-not-arrive")).post(body).build()));
                Future<net.hasor.nhttp.client.Response> result = call.get().executeAsync();
                callPublished.countDown();

                assertNull(result.get(5, TimeUnit.SECONDS));
                assertTrue(result.isCancelled(), "call result is cancelled");
                assertNotNull(observed.get(), "body preparation ran");
                assertResponse(client.newCall(request(server.url("/after-prepare-cancel"))).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/after-prepare-cancel");
                assertEquals(1, server.requests.get(), "only successor reaches peer");
            }
            assertEquals(1, observed.get().refCnt(), "only test observer may retain prepared payload after shutdown");
        } finally {
            // After shutdown, release the observer and any ownership exposed by a failed assertion.
            ByteBuf content = observed.get();
            if (content != null) {
                while (content.refCnt() > 0)
                    content.release();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp11Tcp() throws Exception {
        legacyCancellationDuringBodyPreparation(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp2Tcp() throws Exception {
        legacyCancellationDuringBodyPreparation(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp11Tls12() throws Exception {
        legacyCancellationDuringBodyPreparation(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp2Tls12() throws Exception {
        legacyCancellationDuringBodyPreparation(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp11Tls13() throws Exception {
        legacyCancellationDuringBodyPreparation(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyCancellationDuringBodyPreparationReleasesHttp2Tls13() throws Exception {
        legacyCancellationDuringBodyPreparation(true, "TLSv1.3");
    }

    private void legacyCancellationDuringBodyPreparation(boolean h2, String transport) throws Exception {
        AtomicReference<Future<?>> call = new AtomicReference<>();
        AtomicReference<ByteBuf> observed = new AtomicReference<>();
        CountDownLatch published = new CountDownLatch(1);

        try {
            net.hasor.neta.http.client.HttpVersionPolicy policy = h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1;
            try (JettyPeer server = new JettyPeer(h2, true, transport); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(policy, transport, 4000)) {
                ContentBody body = new ContentBody() {
                    @Override
                    protected net.hasor.nhttp.request.PreparedBody doPrepare() throws IOException {
                        try {
                            assertTrue(published.await(5, TimeUnit.SECONDS), "legacy call Future published");
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IOException(failure);
                        }
                        ByteBuf content = ByteBufAllocator.DEFAULT.buffer(7);
                        content.writeBytes("payload".getBytes(StandardCharsets.US_ASCII));
                        observed.set(content.retain());
                        assertTrue(call.get().cancel(), "cancel legacy call during preparation");
                        return net.hasor.nhttp.request.PreparedBody.single(content, "text/plain", 7L);
                    }
                };
                call.set(client.executeAsync(new Request.Builder().url(server.url("/must-not-arrive")).post(body).build()));
                published.countDown();

                assertNull(call.get().get(5, TimeUnit.SECONDS));
                assertTrue(call.get().isCancelled());
                assertNotNull(observed.get());
                net.hasor.neta.http.client.HttpClientResponse next = client.executeAsync(request(server.url("/after-legacy-cancel"))).get(5, TimeUnit.SECONDS);
                assertEquals(200, next.statusCode());
                assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, next.version());
                assertEquals("/after-legacy-cancel", next.bodyText());
                assertEquals(1, server.requests.get(), "only successor reaches peer");
            }
            assertEquals(1, observed.get().refCnt(), "only observer may retain the legacy prepared payload");
        } finally {
            published.countDown();
            ByteBuf content = observed.get();
            if (content != null) {
                while (content.refCnt() > 0)
                    content.release();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp11Tcp() throws Exception {
        bodyPreparationFailure(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp2Tcp() throws Exception {
        bodyPreparationFailure(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp11Tls12() throws Exception {
        bodyPreparationFailure(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp2Tls12() throws Exception {
        bodyPreparationFailure(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp11Tls13() throws Exception {
        bodyPreparationFailure(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPreparationFailurePreservesNextCallOverHttp2Tls13() throws Exception {
        bodyPreparationFailure(true, "TLSv1.3");
    }

    private void bodyPreparationFailure(boolean h2, String transport) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        Path path = Files.createTempFile("nhttp-peer-body-", ".txt");
        Files.writeString(path, "payload");
        try (JettyPeer server = new JettyPeer(h2, true, transport); HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 4000, 1)) {
            int successful = 0;
            HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;

            for (boolean multipart : new boolean[] { false, true }) {
                for (String stage : new String[] { "open", "read", "close" }) {
                    IOException expected = new IOException("injected body " + stage);
                    AtomicInteger closes = new AtomicInteger();
                    ContentBody body = ContentBody.stream(() -> {
                        if (StringUtils.equals("open", stage)) {
                            throw expected;
                        }
                        return new InputStream() {
                            private final byte[] content = "payload".getBytes(StandardCharsets.US_ASCII);
                            private       int    offset;

                            @Override
                            public int read() throws IOException {
                                if (offset < content.length) {
                                    return content[offset++] & 0xff;
                                }
                                if (StringUtils.equals("read", stage)) {
                                    throw expected;
                                }

                                return -1;
                            }

                            @Override
                            public void close() throws IOException {
                                closes.incrementAndGet();
                                if (StringUtils.equals("close", stage)) {
                                    throw expected;
                                }
                            }
                        };
                    });
                    if (multipart) {
                        body = MultipartBody.builder().part("field", "data.txt", body).build();
                    }
                    Request upload = new Request.Builder().url(server.url("/must-not-arrive")).post(body).build();
                    assertSame(expected, failure(client.newCall(upload).executeAsync(), stage));
                    assertEquals(StringUtils.equals("open", stage) ? 0 : 1, closes.get());
                    assertResponse(client.newCall(request(server.url("/after-prepare"))).executeAsync().get(5, TimeUnit.SECONDS), version, "/after-prepare");
                    assertEquals(++successful, server.requests.get());
                }
            }
            File changedMetadata = new File(path.toString()) {
                @Override
                public long length() {
                    return 999;
                }
            };
            Request upload = new Request.Builder().url(server.url("/prepared-body")).post(ContentBody.file(changedMetadata)).build();
            assertResponse(client.newCall(upload).executeAsync().get(5, TimeUnit.SECONDS), version, "7:payload");
            assertEquals(++successful, server.requests.get());
            if (!StringUtils.equals("TCP", transport)) {
                assertEquals(h2 ? "h2" : "http/1.1", server.negotiatedAlpn.get(3, TimeUnit.SECONDS));
                assertEquals(transport, server.negotiatedTls.get(3, TimeUnit.SECONDS));
            }
        } finally {
            Files.delete(path);
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while ((metric.totalActiveAllocations() != allocations || metric.totalActiveBytes() != bytes) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp11Tcp() throws Exception {
        multipartReadableBuffer(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp2Tcp() throws Exception {
        multipartReadableBuffer(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp11Tls12() throws Exception {
        multipartReadableBuffer(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp2Tls12() throws Exception {
        multipartReadableBuffer(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp11Tls13() throws Exception {
        multipartReadableBuffer(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartReadableBufferReachesJettyOverHttp2Tls13() throws Exception {
        multipartReadableBuffer(true, "TLSv1.3");
    }

    private void multipartReadableBuffer(boolean h2, String transport) throws Exception {
        try (JettyPeer server = new JettyPeer(h2, true, transport); HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 4000)) {
            for (boolean direct : new boolean[] { false, true }) {
                byte[] data = "prefixpayload".getBytes(StandardCharsets.UTF_8);
                ByteBuf input;
                if (direct) {
                    java.nio.ByteBuffer buffer = java.nio.ByteBuffer.allocateDirect(data.length);
                    buffer.put(data).flip();
                    input = ByteBuf.wrap(buffer.asReadOnlyBuffer());
                } else {
                    input = ByteBuf.wrap(data);
                }
                input.skipReadableBytes(6);
                input.retain();
                try {
                    Request upload = new Request.Builder().url(server.url("/multipart-buffer")).post(MultipartBody.builder().part("field", "payload.txt", ContentBody.byteBuf(input)).build()).build();
                    assertResponse(client.newCall(upload).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "1:field:payload.txt:payload");
                    assertEquals(6, input.readerIndex());
                    assertEquals(1, input.refCnt());
                } finally {
                    while (input.refCnt() > 0)
                        input.release();
                }
            }
            assertResponse(client.newCall(request(server.url("/after-upload"))).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/after-upload");
            assertEquals(3, server.requests.get());
            if (!StringUtils.equals("TCP", transport)) {
                assertEquals(h2 ? "h2" : "http/1.1", server.negotiatedAlpn.get(3, TimeUnit.SECONDS));
                assertEquals(transport, server.negotiatedTls.get(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void http11StartsWithOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.HTTP_1_1, false);
    }

    @Test
    public void http2StartsWithOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.HTTP_2, true);
    }

    @Test
    public void autoNegotiatesHttp11WithOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.AUTO, false);
    }

    @Test
    public void autoNegotiatesHttp2WithOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.AUTO, true);
    }

    private void exchanges(HttpVersionPolicy policy, boolean h2) throws Exception {
        exchanges(policy, h2, "TLSv1.3");
    }

    private void exchanges(HttpVersionPolicy policy, boolean h2, String protocol) throws Exception {
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            HttpVersion expected = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
            assertResponse(client.newCall(request(server.url("/first"))).executeAsync().get(5, TimeUnit.SECONDS), expected, "/first");
            List<Future<Response>> responses = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                responses.add(client.newCall(request(server.url("/parallel-" + i))).executeAsync());
            }
            for (int i = 0; i < responses.size(); i++) {
                assertResponse(responses.get(i).get(5, TimeUnit.SECONDS), expected, "/parallel-" + i);
            }

            assertEquals(7, server.requests.get(), "a ready notification must not resend the request");
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    public void http11StartsWithTls12AndOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.HTTP_1_1, false, "TLSv1.2");
    }

    @Test
    public void http2StartsWithTls12AndOneIoThread() throws Exception {
        exchanges(HttpVersionPolicy.HTTP_2, true, "TLSv1.2");
    }

    @Test
    public void autoUsesHttp11WhenServerDoesNotNegotiateAlpn() throws Exception {
        try (JettyPeer server = new JettyPeer(false, false); HttpClient client = client(HttpVersionPolicy.AUTO, 4000)) {
            assertResponse(client.newCall(request(server.url("/fallback"))).executeAsync().get(5, TimeUnit.SECONDS), HttpVersion.HTTP_1_1, "/fallback");
            assertEquals(1, server.requests.get());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyHandshakeTimeoutClosesTransportAndPreservesTheNextCall() throws Exception {
        legacyHandshakeTermination(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyHandshakeCancellationClosesTransportAndPreservesTheNextCall() throws Exception {
        legacyHandshakeTermination(true);
    }

    private void legacyHandshakeTermination(boolean cancel) throws Exception {
        for (boolean h2 : new boolean[] { false, true }) {
            for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
                try (StalledPeer stalled = new StalledPeer(); JettyPeer peer = new JettyPeer(h2, true, tls); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(h2, tls, cancel ? 5000 : 1000)) {
                    Future<net.hasor.neta.http.client.HttpClientResponse> pending = client.executeAsync(request(stalled.url()));
                    stalled.acceptClientHello();
                    if (cancel) {
                        assertTrue(pending.cancel());
                        assertTrue(pending.isCancelled());
                    } else {
                        try {
                            pending.get(5, TimeUnit.SECONDS);
                            fail("stalled TLS handshake succeeded");
                        } catch (ExecutionException expected) {
                            assertInstanceOf(IOException.class, expected.getCause(), expected.toString());
                            Throwable cause = expected;
                            while (cause != null && !(cause instanceof java.util.concurrent.TimeoutException)) {
                                cause = cause.getCause();
                            }
                            assertNotNull(cause, "missing handshake timeout cause");
                        }
                    }
                    stalled.awaitEof();
                    net.hasor.neta.http.client.HttpClientResponse response = client.executeAsync(request(peer.url("/after-stalled-handshake"))).get(5, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                    assertEquals("/after-stalled-handshake", response.bodyText());
                    assertEquals(1, peer.requests.get());
                }
            }
        }
    }

    private net.hasor.neta.http.client.NetaHttpClient legacyClient(boolean h2, String tls, long timeout) throws Exception {
        return legacyClient(h2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1, tls, timeout);
    }

    @ParameterizedTest
    @CsvSource({ "TCP,CANCEL", "TLSv1.2,CANCEL", "TLSv1.3,CANCEL", "TLSv1.2,CONNECT_TIMEOUT", "TLSv1.3,CONNECT_TIMEOUT", "TCP,CALL_TIMEOUT", "TLSv1.2,CALL_TIMEOUT", "TLSv1.3,CALL_TIMEOUT" })
    public void cancellingOrTimingOutAStalledCallClosesItsSocket(String protocol, ConnectTermination termination) throws Exception {
        boolean tls = !StringUtils.equals("TCP", protocol);
        long connectTimeout = termination == ConnectTermination.CONNECT_TIMEOUT ? 1500 : 10000;
        long callTimeout = termination == ConnectTermination.CALL_TIMEOUT ? 1500 : 15000;
        for (boolean h2 : new boolean[] { false, true }) {
            HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
            try (StalledPeer stalled = new StalledPeer(tls); JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, connectTimeout, 64, callTimeout)) {
                Call call = client.newCall(request(stalled.url()));
                Future<Response> result = call.executeAsync();
                AtomicInteger terminals = new AtomicInteger();
                CountDownLatch completed = new CountDownLatch(1);
                result.onFinal(done -> {
                    terminals.incrementAndGet();
                    completed.countDown();
                });

                stalled.acceptRequestStart();
                if (termination == ConnectTermination.CANCEL) {
                    assertTrue(h2 ? result.cancel() : call.cancel());
                    assertTrue(result.isCancelled());
                } else {
                    assertEquals(termination == ConnectTermination.CALL_TIMEOUT ? "call timed out" : "connect timed out", failure(result).getMessage());
                }
                assertTrue(completed.await(5, TimeUnit.SECONDS));
                assertEquals(1, terminals.get());
                stalled.awaitEof();

                assertResponse(client.newCall(request(server.url("/healthy"))).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/healthy");
                assertEquals(1, server.requests.get());
            }
        }
    }

    public enum ConnectTermination {
        CANCEL,
        CONNECT_TIMEOUT,
        CALL_TIMEOUT
    }

    @ParameterizedTest
    @CsvSource({ "TCP,false", "TLSv1.2,false", "TLSv1.3,false", "TCP,true", "TLSv1.2,true", "TLSv1.3,true" })
    public void legacyCancellationOrDeadlineClosesStalledSocket(String protocol, boolean synchronous) throws Exception {
        boolean tls = !StringUtils.equals("TCP", protocol);
        for (boolean h2 : new boolean[] { false, true }) {
            ExecutorService caller = Executors.newSingleThreadExecutor();
            try (StalledPeer stalled = new StalledPeer(tls); JettyPeer server = new JettyPeer(h2, true, protocol); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(h2, tls ? protocol : "TLSv1.3", 10000)) {
                Request request = request(stalled.url());
                if (synchronous) {
                    java.util.concurrent.Future<IOException> outcome = caller.submit(() -> assertThrows(IOException.class, () -> client.execute(request, 1500)));
                    stalled.acceptRequestStart();
                    assertInstanceOf(TimeoutException.class, outcome.get(5, TimeUnit.SECONDS).getCause());
                } else {
                    Future<net.hasor.neta.http.client.HttpClientResponse> result = client.executeAsync(request);
                    stalled.acceptRequestStart();
                    assertTrue(result.cancel());
                    assertTrue(result.isCancelled());
                }
                stalled.awaitEof();

                net.hasor.neta.http.client.HttpClientResponse response = client.execute(request(server.url("/healthy")), 5000);
                assertEquals(200, response.statusCode());
                assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                assertEquals("/healthy", response.bodyText());
                assertEquals(1, server.requests.get());
            } finally {
                caller.shutdownNow();
                assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    public void interruptedQueuedSyncCallIsNeverSent(String protocol) throws Exception {
        for (boolean h2 : new boolean[] { false, true }) {
            ExecutorService caller = Executors.newSingleThreadExecutor();
            try (JettyPeer server = new JettyPeer(h2, true, protocol); StalledPeer stalled = new StalledPeer(); HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 10000, 1)) {
                Future<Response> first = client.newCall(request(stalled.url())).executeAsync();
                stalled.acceptClientHello();
                Call abandoned = client.newCall(request(server.url("/must-not-send")));
                AtomicReference<Thread> callerThread = new AtomicReference<>();
                java.util.concurrent.Future<IOException> outcome = caller.submit(() -> {
                    callerThread.set(Thread.currentThread());
                    IOException failure = assertThrows(IOException.class, abandoned::execute);
                    assertTrue(Thread.currentThread().isInterrupted(), "caller interrupt must be preserved");
                    return failure;
                });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!abandoned.isExecuted() && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertTrue(abandoned.isExecuted());
                assertFalse(first.isDone(), "the first call must still occupy the sole dispatcher slot");
                callerThread.get().interrupt();
                assertInstanceOf(InterruptedException.class, outcome.get(5, TimeUnit.SECONDS).getCause());
                first.cancel();
                stalled.awaitEof();
                assertResponse(client.newCall(request(server.url("/healthy"))).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/healthy");
                assertEquals(1, server.requests.get(), "the interrupted call must never reach the peer");
            } finally {
                caller.shutdownNow();
                assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    private net.hasor.neta.http.client.NetaHttpClient legacyClient(net.hasor.neta.http.client.HttpVersionPolicy policy, String tls, long timeout) {
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { tls });
        return new net.hasor.neta.http.client.NetaHttpClient(new net.hasor.neta.http.client.HttpClientConfig().ssl(ssl).timeoutMillis(timeout).versionPolicy(policy));
    }

    @Test
    public void http11InterimResponsesDoNotFinishTheCall() throws Exception {
        interimResponses(false);
    }

    @Test
    public void http2InterimResponsesDoNotFinishTheCall() throws Exception {
        interimResponses(true);
    }

    private void interimResponses(boolean h2) throws Exception {
        try (JettyPeer server = new JettyPeer(h2, true); HttpClient client = client(HttpVersionPolicy.AUTO, 4000)) {
            Response response = client.newCall(request(server.url("/interim"))).executeAsync().get(5, TimeUnit.SECONDS);
            assertResponse(response, h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/interim");
            assertNull(response.header("x-interim"));
            assertEquals(1, server.requests.get());
        }
    }

    @Test
    public void legacyHttp11InterimResponsesDoNotFinishSyncCall() throws Exception {
        legacyInterimResponses(false);
    }

    @Test
    public void legacyHttp11InterimResponsesDoNotFinishAsyncCall() throws Exception {
        legacyInterimResponses(true);
    }

    private void legacyInterimResponses(boolean async) throws Exception {
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (net.hasor.neta.http.client.HttpVersionPolicy policy : new net.hasor.neta.http.client.HttpVersionPolicy[] { net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1, net.hasor.neta.http.client.HttpVersionPolicy.AUTO }) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(clientTls);
                ssl.setProtocols(new String[] { StringUtils.equals(transport, "TCP") ? "TLSv1.3" : transport });
                try (JettyPeer server = new JettyPeer(false, true, transport); net.hasor.neta.http.client.NetaHttpClient client = new net.hasor.neta.http.client.NetaHttpClient(new net.hasor.neta.http.client.HttpClientConfig().ssl(ssl).timeoutMillis(5000).versionPolicy(policy))) {
                    Request request = request(server.url("/interim"));
                    net.hasor.neta.http.client.HttpClientResponse response = async ? client.executeAsync(request).get(5, TimeUnit.SECONDS) : client.execute(request);
                    assertEquals(HttpVersion.HTTP_1_1, response.version());
                    assertEquals(200, response.statusCode());
                    assertEquals("/interim", response.bodyText());
                    assertNull(response.header("x-interim"));
                    assertEquals(1, server.requests.get());
                    net.hasor.neta.http.client.HttpClientResponse next = client.execute(request(server.url("/after-interim")));
                    assertEquals(200, next.statusCode());
                    assertEquals("/after-interim", next.bodyText());
                }
            }
        }
    }

    @Test
    public void peerClosingDuringHandshakeFailsCallAndDoesNotBlockNextCall() throws Exception {
        try (StalledPeer stalled = new StalledPeer(); JettyPeer server = new JettyPeer(true, true); HttpClient client = client(HttpVersionPolicy.AUTO, 12000)) {
            Future<Response> pending = client.newCall(request(stalled.url())).executeAsync();
            stalled.acceptClientHello();
            stalled.socket.close();
            IOException failure = failure(pending);
            assertFalse(failure.getMessage().contains("timed out"), failure.toString());
            assertResponse(client.newCall(request(server.url("/after-close"))).executeAsync().get(5, TimeUnit.SECONDS), HttpVersion.HTTP_2_0, "/after-close");
        }
    }

    @Test
    public void clientCloseFinishesHandshakingAndDispatcherQueuedCalls() throws Exception {
        try (StalledPeer stalled = new StalledPeer(); HttpClient client = client(HttpVersionPolicy.AUTO, 12000, 1)) {
            Future<Response> active = client.newCall(request(stalled.url())).executeAsync();
            stalled.acceptClientHello();
            Future<Response> queued = client.newCall(request(stalled.url())).executeAsync();
            assertFalse(queued.isDone());
            client.close();
            failure(active);
            failure(queued);
            stalled.awaitEof();
        }
    }

    @Test
    public void clientCloseFinishesCallWhosePeerHasNotResponded() throws Exception {
        try (StalledPeer stalled = new StalledPeer(false); HttpClient client = client(HttpVersionPolicy.HTTP_1_1, 12000)) {
            Future<Response> pending = client.newCall(request(stalled.url())).executeAsync();
            stalled.acceptRequestStart();
            client.close();
            assertEquals("client is closed", failure(pending).getMessage());
            stalled.awaitEof();
        }
    }

    @Test
    public void stalledHandshakeDoesNotBlockAnotherConnectionAndCanBeCancelled() throws Exception {
        try (JettyPeer server = new JettyPeer(true, true); StalledPeer stalled = new StalledPeer(); HttpClient client = client(HttpVersionPolicy.AUTO, 12000)) {
            Call pending = client.newCall(request(stalled.url()));
            Future<Response> pendingResult = pending.executeAsync();
            stalled.acceptClientHello();
            try {
                assertResponse(client.newCall(request(server.url("/unblocked"))).executeAsync().get(5, TimeUnit.SECONDS), HttpVersion.HTTP_2_0, "/unblocked");
                assertFalse(pendingResult.isDone());
            } finally {
                pending.cancel();
            }
            assertTrue(pendingResult.isCancelled());
            stalled.awaitEof();

            assertResponse(client.newCall(request(server.url("/after-cancel"))).executeAsync().get(5, TimeUnit.SECONDS), HttpVersion.HTTP_2_0, "/after-cancel");
            assertEquals(2, server.requests.get());
        }
    }

    @Test
    public void connectTimeoutIncludesTlsHandshakeAndReleasesSocket() throws Exception {
        try (StalledPeer stalled = new StalledPeer(); HttpClient client = client(HttpVersionPolicy.AUTO, 500)) {
            Future<Response> pending = client.newCall(request(stalled.url())).executeAsync();
            stalled.acceptClientHello();
            IOException failure = failure(pending);
            assertEquals("connect timed out", failure.getMessage());
            stalled.awaitEof();
        }
    }

    @Test
    public void forcedHttp2RequiresNegotiatedAlpn() throws Exception {
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            try (JettyPeer server = new JettyPeer(false, false, tls); HttpClient client = client(HttpVersionPolicy.HTTP_2, 4000)) {
                IOException failure = failure(client.newCall(request(server.url("/no-alpn"))).executeAsync());
                assertNoAlpnRequest(server, failure);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyForcedHttp2RequiresAlpnTls12Sync() throws Exception {
        legacyMissingAlpn("TLSv1.2", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyForcedHttp2RequiresAlpnTls12Async() throws Exception {
        legacyMissingAlpn("TLSv1.2", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyForcedHttp2RequiresAlpnTls13Sync() throws Exception {
        legacyMissingAlpn("TLSv1.3", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyForcedHttp2RequiresAlpnTls13Async() throws Exception {
        legacyMissingAlpn("TLSv1.3", true);
    }

    private void legacyMissingAlpn(String tls, boolean asynchronous) throws Exception {
        try (JettyPeer server = new JettyPeer(false, false, tls); JettyPeer next = new JettyPeer(true, true, tls); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(true, tls, 3000)) {
            Throwable failure;
            try {
                Request request = request(server.url("/no-alpn"));
                if (asynchronous) {
                    client.executeAsync(request).get(5, TimeUnit.SECONDS);
                } else {
                    client.execute(request);
                }
                throw new AssertionError("HTTP/2 was accepted without ALPN");
            } catch (IOException | ExecutionException expected) {
                failure = expected;
            }
            assertNoAlpnRequest(server, failure);
            Request request = request(next.url("/after-alpn-rejection"));
            net.hasor.neta.http.client.HttpClientResponse response = asynchronous ? client.executeAsync(request).get(5, TimeUnit.SECONDS) : client.execute(request);
            assertEquals(200, response.statusCode());
            assertEquals(HttpVersion.HTTP_2_0, response.version());
            assertEquals("/after-alpn-rejection", response.bodyText());
            assertEquals("h2", next.negotiatedAlpn.get(5, TimeUnit.SECONDS));
            assertEquals(1, next.requests.get());
        }
    }

    private static void assertNoAlpnRequest(JettyPeer server, Throwable failure) throws Exception {
        // Early rejection may close before Jetty publishes handshake success; count plaintext through EOF.
        assertEquals(0L, server.closedHttpBytes.get(5, TimeUnit.SECONDS).longValue(), "HTTP bytes sent without ALPN; client failure=" + failure);
        assertEquals(0, server.requests.get());
        Throwable cause = failure;
        while (cause != null && (cause.getMessage() == null || !cause.getMessage().contains("ALPN"))) {
            cause = cause.getCause();
        }
        assertNotNull(cause, "missing ALPN failure: " + failure);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAutoNegotiatesHttp2() throws Exception {
        legacyAutoNegotiates(true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAutoNegotiatesHttp11() throws Exception {
        legacyAutoNegotiates(false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAutoFallsBackWithoutAlpn() throws Exception {
        legacyAutoNegotiates(false, false);
    }

    private void legacyAutoNegotiates(boolean h2, boolean alpn) throws Exception {
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean asynchronous : new boolean[] { false, true }) {
                try (JettyPeer server = new JettyPeer(h2, alpn, tls); net.hasor.neta.http.client.NetaHttpClient client = legacyClient(net.hasor.neta.http.client.HttpVersionPolicy.AUTO, tls, 3000)) {
                    Request request = request(server.url("/auto-alpn"));
                    net.hasor.neta.http.client.HttpClientResponse response = asynchronous ? client.executeAsync(request).get(5, TimeUnit.SECONDS) : client.execute(request);
                    assertEquals(200, response.statusCode());
                    assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                    assertEquals("/auto-alpn", response.bodyText());
                    assertEquals(alpn ? h2 ? "h2" : "http/1.1" : "", server.negotiatedAlpn.get(5, TimeUnit.SECONDS));
                    assertEquals(1, server.requests.get());
                }
            }
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11TargetComponentsSurviveTcp() throws Exception {
        targetComponents(false, "TCP");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetComponentsSurviveTcp() throws Exception {
        targetComponents(true, "TCP");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11TargetComponentsSurviveTls12() throws Exception {
        targetComponents(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11TargetComponentsSurviveTls13() throws Exception {
        targetComponents(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetComponentsSurviveTls12() throws Exception {
        targetComponents(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetComponentsSurviveTls13() throws Exception {
        targetComponents(true, "TLSv1.3");
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2SendsAnEightThousandOctetRequestTarget(String transport) throws Exception {
        String path = "/long/";
        String query = "?literal=%2f+%20&end=";
        String target = path + "x".repeat(8000 - path.length() - query.length()) + query;
        AbstractHandler handler = new AbstractHandler() {
            @Override
            public void handle(String ignored, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                byte[] original = base.getHttpURI().getPathQuery().getBytes(StandardCharsets.US_ASCII);
                response.setStatus(200);
                response.setContentLength(original.length);
                response.getOutputStream().write(original);
                base.setHandled(true);
            }
        };
        try (JettyPeer peer = new JettyPeer(true, true, transport, handler); HttpClient modern = client(HttpVersionPolicy.HTTP_2, 5000); var legacy = legacyClient(true, transport, 5000)) {
            // Keep the request within the peer's header budget with just the required pseudo-fields.
            Request request = new Request.Builder().url(peer.url(target)).header("User-Agent", "").build();
            assertEquals(target, modern.newCall(request).execute().bodyText());
            assertEquals(target, modern.newCall(request).executeAsync().get(5, TimeUnit.SECONDS).bodyText());
            assertEquals(target, legacy.execute(request).bodyText());
            assertEquals(target, legacy.executeAsync(request).get(5, TimeUnit.SECONDS).bodyText());
        }
    }

    private void targetComponents(boolean h2, String protocol) throws Exception {
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            int exchanges = 0;
            for (int source = 0; source < 3; source++) {
                for (String target : new String[] { "/", "/?", "/path/", "/path?flag", "/path?flag=", "/path?flag&&x=%2F&", "/path?x=%2f&x=+", "/a%20b", "/a+b" }) {
                    String url = server.url(target);
                    Request.Builder builder = new Request.Builder();
                    if (source == 0) {
                        builder.url(url);
                    } else if (source == 1) {
                        builder.url(HttpUrl.of(url));
                    } else {
                        builder.url(HttpUrl.builder(url).build());
                    }
                    Response response = client.newCall(builder.build()).executeAsync().get(5, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                    assertEquals(target, response.header("X-Wire-Target"), "source=" + source + ", target=" + target);
                    exchanges++;
                }
            }
            Request withSpace = new Request.Builder().url(HttpUrl.builder(server.url("")).addPathSegment("a b").build()).build();
            Response response = client.newCall(withSpace).executeAsync().get(5, TimeUnit.SECONDS);
            assertEquals(200, response.statusCode());
            assertEquals("/a%20b", response.header("X-Wire-Target"));
            assertEquals(exchanges + 1, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp11Tcp() throws Exception {
        urlComponentBoundaries(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp2Tcp() throws Exception {
        urlComponentBoundaries(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp11Tls12() throws Exception {
        urlComponentBoundaries(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp2Tls12() throws Exception {
        urlComponentBoundaries(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp11Tls13() throws Exception {
        urlComponentBoundaries(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void urlComponentBoundariesHttp2Tls13() throws Exception {
        urlComponentBoundaries(true, "TLSv1.3");
    }

    private void urlComponentBoundaries(boolean h2, String protocol) throws Exception {
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, !StringUtils.equals("TCP", protocol), protocol); HttpClient client = client(policy, 4000)) {
            List<String> escaped = new ArrayList<>();
            int exchanges = 0;

            for (int component = 0; component < 4; component++) {
                HttpUrl url;
                try {
                    HttpUrl.Builder builder = HttpUrl.builder(server.url("/base?keep=1"));
                    if (component == 0) {
                        builder.addEncodedPathSegment("tail?extra=1");
                    } else if (component == 1) {
                        builder.addEncodedPathSegment("tail#fragment");
                    } else if (component == 2) {
                        builder.addEncodedQueryParameter("name&extra", "value");
                    } else {
                        builder.addEncodedQueryParameter("name", "value#fragment");
                    }
                    url = builder.build();
                } catch (IllegalArgumentException rejected) {
                    continue;
                }
                Response response = client.newCall(new Request.Builder().url(url).build()).executeAsync().get(5, TimeUnit.SECONDS);
                assertEquals(200, response.statusCode());
                exchanges++;
                escaped.add("component=" + component + ", wire=" + response.header("X-Wire-Target"));
            }
            HttpUrl safe = HttpUrl.builder(server.url("/base?keep=1")).addEncodedPathSegment("tail%3Fextra%3D1").addEncodedQueryParameter("name%26extra", "value%23fragment").build();
            Response response = client.newCall(new Request.Builder().url(safe).build()).executeAsync().get(5, TimeUnit.SECONDS);
            assertEquals(200, response.statusCode());
            assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
            assertEquals("/base/tail%3Fextra%3D1?keep=1&name%26extra=value%23fragment", response.header("X-Wire-Target"));
            assertEquals(exchanges + 1, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
            assertTrue(escaped.isEmpty(), "URI component separators reached the peer: " + escaped);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp11Tcp() throws Exception {
        requestFieldNames(false, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp2Tcp() throws Exception {
        requestFieldNames(true, "TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp11Tls12() throws Exception {
        requestFieldNames(false, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp2Tls12() throws Exception {
        requestFieldNames(true, "TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp11Tls13() throws Exception {
        requestFieldNames(false, "TLSv1.3");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void requestFieldNamesSurviveHttp2Tls13() throws Exception {
        requestFieldNames(true, "TLSv1.3");
    }

    @ParameterizedTest
    @CsvSource({ "TCP,false", "TCP,true", "TLSv1.2,false", "TLSv1.2,true", "TLSv1.3,false", "TLSv1.3,true" })
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientsSendOnlyExplicitLanguagePreferences(String transport, boolean h2) throws Exception {
        String languages = "zh-Hant, en-GB;q=0.875, *;q=0.125";
        AbstractHandler handler = new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) {
                String preference = request.getHeader("Accept-Language");
                if (preference != null) {
                    response.setHeader("X-Received-Language", preference);
                }
                response.setStatus(204);
                base.setHandled(true);
            }
        };
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        try (JettyPeer peer = new JettyPeer(h2, true, transport, handler); HttpClient modern = client(policy, 4000); var legacy = legacyClient(h2, transport, 4000)) {
            String url = peer.url("/language");
            Request defaults = new Request.Builder().url(url).build();
            Request configured = new Request.Builder().url(url).header("AcCePt-LaNgUaGe", languages).build();

            var omission = modern.newCall(defaults).execute();
            assertEquals(version, omission.version());
            assertEquals(204, omission.statusCode());
            assertNull(omission.header("X-Received-Language"));
            assertEquals(languages, modern.newCall(configured).executeAsync().get(5, TimeUnit.SECONDS).header("X-Received-Language"));

            var legacyOmission = legacy.execute(defaults);
            assertEquals(version, legacyOmission.version());
            assertEquals(204, legacyOmission.statusCode());
            assertNull(legacyOmission.header("X-Received-Language"));
            assertEquals(languages, legacy.executeAsync(configured).get(5, TimeUnit.SECONDS).header("X-Received-Language"));
        }
    }

    private void requestFieldNames(boolean h2, String protocol) throws Exception {
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 4000)) {
            String url = server.url("/request-fields");
            Request request = new Request.Builder().url(url).header("Host", "old.invalid").header("host", java.net.URI.create(url).getRawAuthority()).addHeader("X-Order", "one").addHeader("x-order", "two").addHeader("X-Order", "three").header("COOKIE", "first=1").cookie("second", "2").header("CONTENT-TYPE", "old/type").contentType("new/type").build();
            Response response = client.newCall(request).executeAsync().get(5, TimeUnit.SECONDS);
            assertEquals(200, response.statusCode());
            assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
            assertEquals("one|two|three", response.header("X-Received-Order"));
            assertEquals("first=1; second=2", response.header("X-Received-Cookie"));
            assertEquals("new/type", response.header("X-Received-Type"));
            assertEquals(java.net.URI.create(url).getRawAuthority(), response.header("X-Received-Host"));
            if (!StringUtils.equals(protocol, "TCP")) {
                assertEquals(protocol, server.negotiatedTls.get(5, TimeUnit.SECONDS));
                assertEquals(h2 ? "h2" : "http/1.1", server.negotiatedAlpn.get(5, TimeUnit.SECONDS));
            }
            Request invalidName = new Request.Builder().url(server.url("/invalid-name")).header("X-Key", "valid").header("X-\u212Aey", "invalid").build();
            IOException rejected = failure(client.newCall(invalidName).executeAsync(), protocol + "/Unicode field alias");
            if (h2) {
                assertTrue(rejected.toString().contains("reset: 1"), rejected.toString());
            } else {
                assertInstanceOf(HttpProtocolException.class, rejected.getCause(), rejected.toString());
            }
            Response successor = client.newCall(new Request.Builder().url(server.url("/after-fields")).build()).executeAsync().get(5, TimeUnit.SECONDS);
            assertEquals(200, successor.statusCode());
            assertEquals("/after-fields", successor.bodyText());
            assertEquals(2, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetSchemeSurvivesTcp() throws Exception {
        targetScheme("TCP");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetSchemeSurvivesTls12() throws Exception {
        targetScheme("TLSv1.2");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2TargetSchemeSurvivesTls13() throws Exception {
        targetScheme("TLSv1.3");
    }

    private void targetScheme(String protocol) throws Exception {
        try (JettyPeer server = new JettyPeer(true, true, protocol); HttpClient client = client(HttpVersionPolicy.HTTP_2, 4000)) {
            String scheme = StringUtils.equals(protocol, "TCP") ? "http" : "https";
            for (boolean forwarded : new boolean[] { false, true }) {
                Request.Builder request = new Request.Builder().url(server.url("/scheme"));
                if (forwarded) {
                    request.header("X-Forwarded-Proto", StringUtils.equals(scheme, "http") ? "https" : "http");
                    request.header("Host", "different.example").header(":authority", "another.example");
                }
                Request target = request.build();
                Response response = client.newCall(target).executeAsync().get(5, TimeUnit.SECONDS);
                assertEquals(200, response.statusCode());
                assertEquals(HttpVersion.HTTP_2_0, response.version());
                assertEquals(scheme, response.header("X-Wire-Scheme"), "forwarded=" + forwarded);
                assertEquals(target.getUri().getRawAuthority(), response.header("X-Wire-Authority"));
            }

            assertEquals(2, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11OptionsTargetTcp() throws Exception {
        methodTarget(false, "TCP", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ConnectTargetTcp() throws Exception {
        methodTarget(false, "TCP", "CONNECT");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11OptionsTargetTls12() throws Exception {
        methodTarget(false, "TLSv1.2", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ConnectTargetTls12() throws Exception {
        methodTarget(false, "TLSv1.2", "CONNECT");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11OptionsTargetTls13() throws Exception {
        methodTarget(false, "TLSv1.3", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ConnectTargetTls13() throws Exception {
        methodTarget(false, "TLSv1.3", "CONNECT");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2OptionsTargetTcp() throws Exception {
        methodTarget(true, "TCP", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2ConnectTargetTcp() throws Exception {
        methodTarget(true, "TCP", "CONNECT");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2OptionsTargetTls12() throws Exception {
        methodTarget(true, "TLSv1.2", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2ConnectTargetTls12() throws Exception {
        methodTarget(true, "TLSv1.2", "CONNECT");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2OptionsTargetTls13() throws Exception {
        methodTarget(true, "TLSv1.3", "OPTIONS");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http2ConnectTargetTls13() throws Exception {
        methodTarget(true, "TLSv1.3", "CONNECT");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp11Tcp() throws Exception {
        responseFields(false, "TCP", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp11Tls12() throws Exception {
        responseFields(false, "TLSv1.2", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp11Tls13() throws Exception {
        responseFields(false, "TLSv1.3", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp2Tcp() throws Exception {
        responseFields(true, "TCP", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp2Tls12() throws Exception {
        responseFields(true, "TLSv1.2", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsHttp2Tls13() throws Exception {
        responseFields(true, "TLSv1.3", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp11Tcp() throws Exception {
        responseFields(false, "TCP", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp11Tls12() throws Exception {
        responseFields(false, "TLSv1.2", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp11Tls13() throws Exception {
        responseFields(false, "TLSv1.3", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp2Tcp() throws Exception {
        responseFields(true, "TCP", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp2Tls12() throws Exception {
        responseFields(true, "TLSv1.2", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseFieldsLegacyHttp2Tls13() throws Exception {
        responseFields(true, "TLSv1.3", true);
    }

    private void responseFields(boolean h2, String protocol, boolean legacy) throws Exception {
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        try (JettyPeer peer = new JettyPeer(h2, true, protocol)) {
            if (legacy) {
                try (net.hasor.neta.http.client.NetaHttpClient client = legacyClient(h2, StringUtils.equals("TCP", protocol) ? "TLSv1.3" : protocol, 4000)) {
                    net.hasor.neta.http.client.HttpClientResponse result = client.executeAsync(request(peer.url("/response-fields"))).get(5, TimeUnit.SECONDS);
                    assertEquals(version, result.version());
                    assertEquals("/response-fields", result.bodyText());
                    verifyResponseFields(result.allHeaders(), result::headers, result::header);
                    assertEquals("/after-response-fields", client.executeAsync(request(peer.url("/after-response-fields"))).get(5, TimeUnit.SECONDS).bodyText());
                }
            } else {
                try (HttpClient client = client(h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1, 4000)) {
                    Response result = client.newCall(request(peer.url("/response-fields"))).executeAsync().get(5, TimeUnit.SECONDS);
                    assertEquals(version, result.version());
                    assertEquals("/response-fields", result.bodyText());
                    verifyResponseFields(result.allHeaders(), result::headers, result::header);
                    assertEquals("/after-response-fields", client.newCall(request(peer.url("/after-response-fields"))).executeAsync().get(5, TimeUnit.SECONDS).bodyText());
                }
            }
            assertEquals(2, peer.requests.get());
            if (!StringUtils.equals("TCP", protocol)) {
                assertEquals(protocol, peer.negotiatedTls.get(5, TimeUnit.SECONDS));
                assertEquals(h2 ? "h2" : "http/1.1", peer.negotiatedAlpn.get(5, TimeUnit.SECONDS));
            }
        }
    }

    private void verifyResponseFields(java.util.Map<String, List<String>> all, java.util.function.Function<String, List<String>> values, java.util.function.Function<String, String> first) {
        assertEquals(List.of("one", "two", "three"), values.apply("X-ORDER"));
        assertEquals(1, all.keySet().stream().filter(name -> StringUtils.equalsIgnoreCase(name, "x-order")).count(), "one logical field");
        assertEquals(List.of("a=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT", "b=2; Path=/"), values.apply("SET-COOKIE"));
        assertEquals("one", first.apply("x-OrDeR"));
        assertNull(first.apply("X-\u212Aey"));
        assertEquals("ascii", first.apply("x-key"));
        List<String> snapshot = all.entrySet().stream().filter(entry -> StringUtils.equalsIgnoreCase(entry.getKey(), "x-order")).findFirst().orElseThrow().getValue();
        assertThrows(UnsupportedOperationException.class, () -> snapshot.add("changed"));
        assertThrows(UnsupportedOperationException.class, () -> values.apply("x-order").clear());
        assertEquals(List.of("one", "two", "three"), values.apply("X-Order"));
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsContentAdmissionOverTcp() throws Exception {
        optionsContentAdmission("TCP");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsContentAdmissionOverTls12() throws Exception {
        optionsContentAdmission("TLSv1.2");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void optionsContentAdmissionOverTls13() throws Exception {
        optionsContentAdmission("TLSv1.3");
    }

    private void optionsContentAdmission(String protocol) throws Exception {
        Queue<ByteBuf> observed = new ConcurrentLinkedQueue<>();
        try {
            for (HttpVersionPolicy policy : new HttpVersionPolicy[] { HttpVersionPolicy.HTTP_1_1, HttpVersionPolicy.HTTP_2, HttpVersionPolicy.AUTO }) {
                boolean h2 = policy == HttpVersionPolicy.HTTP_2 || policy == HttpVersionPolicy.AUTO && !StringUtils.equals("TCP", protocol);
                HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;

                try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
                    int accepted = 0;
                    for (String type : new String[] { null, "", "not-a-media-type", "text/plain; charset = UTF-8" }) {
                        ContentBody body = new ContentBody() {
                            @Override
                            protected net.hasor.nhttp.request.PreparedBody doPrepare() {
                                ByteBuf content = ByteBuf.wrap("payload".getBytes(StandardCharsets.US_ASCII));
                                observed.add(content.retain());
                                return net.hasor.nhttp.request.PreparedBody.single(content, null, 7L);
                            }
                        };
                        Request.Builder invalid = new Request.Builder().url(server.url("/options-content")).method("OPTIONS").body(body);
                        if (type != null) {
                            invalid.header("Content-Type", type);
                        }
                        IOException rejected = failure(client.newCall(invalid.build()).executeAsync(), protocol + "/" + policy + "/" + type);
                        if (h2) {
                            assertTrue(rejected.toString().contains("reset: 1"), rejected.toString());
                        } else {
                            assertInstanceOf(HttpProtocolException.class, rejected.getCause(), rejected.toString());
                        }
                        Request valid = new Request.Builder().url(server.url("/options-content")).method("OPTIONS").body(ContentBody.text("payload")).build();
                        Response response = client.newCall(valid).executeAsync().get(5, TimeUnit.SECONDS);
                        assertResponse(response, version, "OPTIONS:payload");
                        assertTrue(StringUtils.equalsIgnoreCase("text/plain; charset=utf-8", response.header("X-Received-Type")), response.header("X-Received-Type"));
                        assertEquals(++accepted, server.requests.get(), "rejected requests must not reach the peer handler");
                    }
                    Request unknownLength = new Request.Builder().url(server.url("/options-content")).method("OPTIONS").header("Content-Type", "application/x-test; p=\"two words\"").body(ContentBody.stream(new java.io.ByteArrayInputStream("streamed".getBytes(StandardCharsets.US_ASCII)))).build();
                    Response response = client.newCall(unknownLength).executeAsync().get(5, TimeUnit.SECONDS);
                    assertResponse(response, version, "OPTIONS:streamed");
                    assertEquals("application/x-test; p=\"two words\"", response.header("X-Received-Type"));
                    assertEquals(++accepted, server.requests.get());
                    assertTrue(server.errors.isEmpty(), server.errors.toString());
                }
            }
            assertEquals(12, observed.size(), "all rejected bodies were prepared");
            for (ByteBuf content : observed)
                assertEquals(1, content.refCnt(), "only the test observer retains rejected content");
        } finally {
            for (ByteBuf content : observed)
                content.release();
        }
    }

    private void methodTarget(boolean h2, String protocol, String method) throws Exception {
        if (h2 && StringUtils.equals(method, "CONNECT")) {
            connectTarget(protocol);
            return;
        }

        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            boolean options = StringUtils.equals(method, "OPTIONS");
            String maxForwards = "18446744073709551616";
            String[] paths = options ? new String[] { "", "/", "?", "?flag", "/?", "/path?x=%2f" } : new String[] { "", "/ignored?query" };
            for (String path : paths) {
                Request.Builder builder = new Request.Builder().url(server.url(path)).method(method);
                if (options) {
                    builder.header("mAx-FoRwArDs", "\t" + maxForwards + " ");
                }

                Request request = builder.build();
                Response response = client.newCall(request).executeAsync().get(5, TimeUnit.SECONDS);
                assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, response.version());
                if (options) {
                    assertEquals(200, response.statusCode());
                    String expected = StringUtils.isEmpty(path) ? "*" : path.startsWith("?") ? "/" + path : path;
                    assertEquals(expected, response.header("X-Wire-Target"), "path=" + path);
                    assertEquals(maxForwards, response.header("X-Received-Max-Forwards"));
                } else {
                    assertEquals(403, response.statusCode());
                    assertEquals(request.getUri().getRawAuthority(), response.header("X-Wire-Authority"));
                }
            }

            assertEquals(paths.length, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    private void connectTarget(String protocol) throws Exception {
        try (OkHttpConnectPeer server = new OkHttpConnectPeer(protocol); HttpClient client = client(HttpVersionPolicy.HTTP_2, 4000)) {
            for (String path : new String[] { "", "/ignored?query" }) {
                Request request = new Request.Builder().url(server.url(path)).method("CONNECT").build();
                Response response = client.newCall(request).executeAsync().get(5, TimeUnit.SECONDS);
                assertEquals(HttpVersion.HTTP_2_0, response.version());
                assertEquals(403, response.statusCode());
                assertEquals(request.getUri().getRawAuthority(), response.header("X-Wire-Authority"));
            }
            assertEquals(2, server.requests.get());
            assertTrue(server.errors.isEmpty(), server.errors.toString());
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void traceCredentialsAreRejectedOverTcp() throws Exception {
        traceCredentials("TCP");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void traceCredentialsAreRejectedOverTls12() throws Exception {
        traceCredentials("TLSv1.2");
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void traceCredentialsAreRejectedOverTls13() throws Exception {
        traceCredentials("TLSv1.3");
    }

    private void traceCredentials(String protocol) throws Exception {
        rejectedInitialFields(protocol, true);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outboundFieldErrorsReachTheCallerOverTcp() throws Exception {
        rejectedInitialFields("TCP", false);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outboundFieldErrorsReachTheCallerOverTls12() throws Exception {
        rejectedInitialFields("TLSv1.2", false);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outboundFieldErrorsReachTheCallerOverTls13() throws Exception {
        rejectedInitialFields("TLSv1.3", false);
    }

    private void rejectedInitialFields(String protocol, boolean trace) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();

        for (HttpVersionPolicy policy : new HttpVersionPolicy[] { HttpVersionPolicy.HTTP_1_1, HttpVersionPolicy.HTTP_2, HttpVersionPolicy.AUTO }) {
            boolean h2 = policy == HttpVersionPolicy.HTTP_2 || policy == HttpVersionPolicy.AUTO && !StringUtils.equals("TCP", protocol);
            try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
                int accepted = 0;
                String[] names = trace ? new String[] { "Authorization", "pRoXy-AuThOrIzAtIoN", "cOoKiE" } : new String[] { "X-Invalid" };

                for (String name : names) {
                    Request request = new Request.Builder().url(server.url("/rejected")).method(trace ? "TRACE" : "GET").header(name, trace ? "private-test-value" : "\u0000").build();
                    IOException rejected = failure(client.newCall(request).executeAsync(), protocol + "/" + policy + "/" + name);
                    assertFalse(rejected.toString().contains("private-test-value"), rejected.toString());
                    if (h2) {
                        assertTrue(rejected.toString().contains("reset: 1"), rejected.toString());
                    } else {
                        assertInstanceOf(HttpProtocolException.class, rejected.getCause(), rejected.toString());
                        if (trace) {
                            assertTrue(rejected.toString().contains("TRACE"), rejected.toString());
                        }
                    }

                    assertResponse(client.newCall(request(server.url("/healthy"))).executeAsync().get(5, TimeUnit.SECONDS), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/healthy");
                    assertEquals(++accepted, server.requests.get());
                }
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            }
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while ((metric.totalActiveAllocations() != allocations || metric.totalActiveBytes() != bytes) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }

        assertEquals(allocations, metric.totalActiveAllocations(), protocol + " rejected request retained buffers");
        assertEquals(bytes, metric.totalActiveBytes(), protocol + " rejected request retained bytes");
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(30)
    public void rangeAndConditionalHeadersSurviveAnIndependentPeer(boolean h2, String protocol) throws Exception {
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        HttpVersion version = h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            Request partial = new Request.Builder().url(server.url("/range/partial")).header("rAnGe", "ByTeS=2-4").header("iF-rAnGe", "\"current\"").build();
            assertRangeResponse(206, version, "bytes 2-4/10", "234", client.newCall(partial).execute());

            Request changed = new Request.Builder().url(server.url("/range/changed")).header("Range", "bytes=2-4").header("If-Range", "\"previous\"").build();
            assertRangeResponse(200, version, null, "0123456789", client.newCall(changed).execute());

            Request cached = new Request.Builder().url(server.url("/range/cached")).header("Range", "bytes=2-4").header("If-None-Match", "W/\"current\"").header("If-Modified-Since", "Wed, 01 Jan 2020 00:00:00 GMT").build();
            assertRangeResponse(304, version, null, "", client.newCall(cached).execute());

            Request precondition = new Request.Builder().url(server.url("/range/precondition")).header("Range", "bytes=2-4").header("If-Match", "\"previous\"").header("If-None-Match", "W/\"current\"").build();
            assertRangeResponse(412, version, null, "", client.newCall(precondition).execute());

            Request unsatisfiable = new Request.Builder().url(server.url("/range/unsatisfiable")).header("Range", "bytes=12-").build();
            assertRangeResponse(416, version, "bytes */10", "", client.newCall(unsatisfiable).execute());
            assertEquals(5, server.requests.get());
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(30)
    public void invalidIfRangeDoesNotReachThePeer(boolean h2, String protocol) throws Exception {
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            Request missingRange = new Request.Builder().url(server.url("/rejected")).header("iF-rAnGe", "\"current\"").build();
            Request weakValidator = new Request.Builder().url(server.url("/rejected")).header("iF-rAnGe", "W/\"current\"").header("rAnGe", "bytes=2-4").build();
            assertAll(() -> assertTrue(failure(client.newCall(missingRange).executeAsync()).getMessage().contains("If-Range requires Range")), () -> assertTrue(failure(client.newCall(weakValidator).executeAsync()).getMessage().contains("strong entity tag")), () -> assertEquals(0, server.requests.get(), "invalid If-Range must not reach the peer"));

            assertResponse(client.newCall(request(server.url("/healthy"))).execute(), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, "/healthy");
            assertEquals(1, server.requests.get());
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,TCP", "true,TCP", "false,TLSv1.2", "true,TLSv1.2", "false,TLSv1.3", "true,TLSv1.3" })
    @Timeout(30)
    public void malformedAndRepeatedIfRangeDoNotReachThePeer(boolean h2, String protocol) throws Exception {
        HttpVersionPolicy policy = h2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
        try (JettyPeer server = new JettyPeer(h2, true, protocol); HttpClient client = client(policy, 4000)) {
            String target = server.url("/rejected");
            Request bare = new Request.Builder().url(target).header("Range", "bytes=0-1").header("If-Range", "garbage").build();
            Request empty = new Request.Builder().url(target).header("Range", "bytes=0-1").header("If-Range", "").build();
            Request copied = new Request.Builder().url(target).header("Range", "bytes=0-1").header("If-Range", "\"one\"").addHeader("if-range", "\"two\"").build();
            Request malformedTag = new Request.Builder().url(target).header("Range", "bytes=0-1").header("If-Range", "\"one\" trailing").build();
            assertAll(() -> failure(client.newCall(bare).executeAsync(), "naked token validator"), () -> failure(client.newCall(empty).executeAsync(), "empty validator"), () -> failure(client.newCall(copied).executeAsync(), "repeated singleton validator"), () -> failure(client.newCall(malformedTag).executeAsync(), "malformed entity-tag validator"), () -> assertEquals(0, server.requests.get(), "malformed If-Range requests escaped to the peer"));

            for (String value : List.of("\"tag,hash\"", "Sun, 06 Nov 1994 08:49:37 GMT", "Sat, 31 Dec 2016 23:59:60 GMT")) {
                Request valid = new Request.Builder().url(server.url("/if-range/echo")).header("Range", "bytes=0-1").header("If-Range", value).build();
                assertResponse(client.newCall(valid).execute(), h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, value);
            }
            assertEquals(3, server.requests.get());
        }
    }

    private static void assertRangeResponse(int status, HttpVersion version, String range, String body, Response response) {
        assertEquals(status, response.statusCode());
        assertEquals(version, response.version());
        assertEquals("\"current\"", response.header("ETag"));
        assertEquals("bytes", response.header("Accept-Ranges"));
        assertEquals(range, response.header("Content-Range"));
        assertEquals(body, response.bodyText());
        if (status == 206) {
            assertEquals("3", response.header("Content-Length"));
        }
    }

    private HttpClient client(HttpVersionPolicy policy, long connectTimeout) throws Exception {
        return client(policy, connectTimeout, 64);
    }

    private HttpClient client(HttpVersionPolicy policy, long connectTimeout, int maxConcurrent) throws Exception {
        return client(policy, connectTimeout, maxConcurrent, 15000);
    }

    private HttpClient client(HttpVersionPolicy policy, long connectTimeout, int maxConcurrent, long callTimeout) {
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { "TLSv1.2", "TLSv1.3" });
        return HttpClient.newBuilder().ssl(ssl).versionPolicy(policy).connectTimeout(connectTimeout).callTimeout(callTimeout).readTimeout(5000).writeTimeout(5000).maxConcurrentCalls(maxConcurrent).build();
    }

    private static Request request(String url) {
        return new Request.Builder().url(url).get().build();
    }

    private static void assertResponse(Response response, HttpVersion version, String body) {
        assertEquals(200, response.statusCode());
        assertEquals(version, response.version());
        assertEquals(body, response.bodyText());
    }

    private static IOException failure(Future<Response> future) throws Exception {
        return failure(future, "request");
    }

    private static IOException failure(Future<Response> future, String scenario) throws Exception {
        try {
            Response response = future.get(5, TimeUnit.SECONDS);
            throw new AssertionError(scenario + ": expected request failure, received " + response.version() + " " + response.statusCode());
        } catch (ExecutionException e) {
            assertInstanceOf(IOException.class, e.getCause(), e.toString());
            return (IOException) e.getCause();
        }
    }

    // Jetty 9.4 requires :scheme/:path even for classic CONNECT. Use OkHttp's native H2 stack here.
    private static final class OkHttpConnectPeer implements AutoCloseable {
        private final ServerSocket           listener;
        private final boolean                secure;
        private final ExecutorService        acceptor    = Executors.newSingleThreadExecutor();
        private final Queue<Socket>          sockets     = new ConcurrentLinkedQueue<>();
        private final Queue<Http2Connection> connections = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable>       errors      = new ConcurrentLinkedQueue<>();
        private final AtomicInteger          requests    = new AtomicInteger();

        private OkHttpConnectPeer(String protocol) throws Exception {
            this.secure = !StringUtils.equals("TCP", protocol);
            this.listener = secure ? serverTls.getServerSocketFactory().createServerSocket() : new ServerSocket();
            this.listener.bind(new InetSocketAddress("127.0.0.1", 0));
            this.acceptor.submit(() -> {
                try {
                    while (!listener.isClosed()) {
                        Socket socket = listener.accept();
                        sockets.add(socket);
                        socket.setSoTimeout(5000);
                        if (socket instanceof SSLSocket ssl) {
                            SSLParameters parameters = ssl.getSSLParameters();
                            parameters.setProtocols(new String[] { protocol });
                            parameters.setApplicationProtocols(new String[] { "h2" });
                            ssl.setSSLParameters(parameters);
                            ssl.startHandshake();
                            assertEquals("h2", ssl.getApplicationProtocol());
                        }
                        Http2Connection connection = new Http2Connection.Builder(false, TaskRunner.INSTANCE).socket(socket).listener(new Http2Connection.Listener() {
                            @Override
                            public void onStream(Http2Stream stream) throws IOException {
                                try {
                                    Headers headers = stream.takeHeaders();
                                    assertEquals("CONNECT", headers.get(":method"));
                                    assertEquals("127.0.0.1:" + listener.getLocalPort(), headers.get(":authority"));
                                    assertNull(headers.get(":path"));
                                    assertNull(headers.get(":scheme"));
                                    requests.incrementAndGet();
                                    stream.writeHeaders(Arrays.asList(new Header(":status", "403"), new Header("x-wire-authority", headers.get(":authority")), new Header("content-length", "0")), true, true);
                                } catch (Throwable error) {
                                    errors.add(error);
                                    stream.closeLater(okhttp3.internal.http2.ErrorCode.PROTOCOL_ERROR);
                                }
                            }
                        }).build();
                        connections.add(connection);
                        connection.start();
                    }
                } catch (Throwable error) {
                    if (!listener.isClosed()) {
                        errors.add(error);
                    }
                }
            });
        }

        private String url(String path) {
            return (secure ? "https" : "http") + "://127.0.0.1:" + listener.getLocalPort() + path;
        }

        @Override
        public void close() throws Exception {
            listener.close();
            for (Socket socket : sockets) {
                socket.close();
            }
            acceptor.shutdownNow();
            assertTrue(acceptor.awaitTermination(5, TimeUnit.SECONDS), "acceptor did not stop");
            for (Http2Connection connection : connections) {
                connection.close();
            }
            assertTrue(errors.isEmpty(), errors.toString());
        }
    }

    private enum ReuseClient {
        MODERN,
        LEGACY_SYNC,
        LEGACY_ASYNC
    }

    @FunctionalInterface
    private interface ReuseCall {
        String send(Request request) throws Exception;
    }

    private static final class ObservedStream {
        private final String  method;
        private final String  path;
        private final String  body;
        private final Session session;
        private final int     streamId;

        private ObservedStream(String method, String path, String body, Stream stream) {
            this.method = method;
            this.path = path;
            this.body = body;
            this.session = stream.getSession();
            this.streamId = stream.getId();
        }
    }

    private static final class ReuseHandler extends AbstractHandler {
        private final BlockingQueue<ObservedStream> requests = new LinkedBlockingQueue<>();
        private final CountDownLatch                respond  = new CountDownLatch(1);

        @Override
        public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
            HttpTransportOverHTTP2 transport = (HttpTransportOverHTTP2) base.getHttpChannel().getHttpTransport();
            String body = new String(request.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            this.requests.add(new ObservedStream(request.getMethod(), target, body, transport.getStream()));
            try {
                if (!this.respond.await(10, TimeUnit.SECONDS)) {
                    throw new IOException("test did not release responses");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }

            byte[] content = target.getBytes(StandardCharsets.UTF_8);
            response.setStatus(200);
            response.setContentLength(content.length);
            response.getOutputStream().write(content);
            base.setHandled(true);
        }

        private ObservedStream nextRequest() throws InterruptedException {
            ObservedStream observed = this.requests.poll(5, TimeUnit.SECONDS);
            assertNotNull(observed, "Jetty did not receive a complete request");
            return observed;
        }
    }

    private static final class JettyPeer implements AutoCloseable {
        private final Server                    server          = new Server();
        private final ServerConnector           connector;
        private final boolean                   secure;
        private final AtomicInteger             requests        = new AtomicInteger();
        private final Queue<Throwable>          errors          = new ConcurrentLinkedQueue<>();
        private final CompletableFuture<String> negotiatedAlpn  = new CompletableFuture<>();
        private final CompletableFuture<String> negotiatedTls   = new CompletableFuture<>();
        private final CompletableFuture<Long>   closedHttpBytes = new CompletableFuture<>();

        private JettyPeer(boolean h2, boolean withAlpn) throws Exception {
            this(h2, withAlpn, "TLSv1.3");
        }

        private JettyPeer(boolean h2, boolean withAlpn, String protocol) throws Exception {
            this(h2, withAlpn, protocol, null);
        }

        private JettyPeer(boolean h2, boolean withAlpn, String protocol, AbstractHandler handler) throws Exception {
            this.secure = !StringUtils.equals("TCP", protocol);
            HttpConfiguration config = new HttpConfiguration();
            config.setMultiPartFormDataCompliance(MultiPartFormDataCompliance.RFC7578);
            HttpConnectionFactory http = new HttpConnectionFactory(config);
            http.addBean(new org.eclipse.jetty.io.Connection.Listener.Adapter() {
                @Override
                public void onClosed(org.eclipse.jetty.io.Connection connection) {
                    closedHttpBytes.complete(connection.getBytesIn());
                }
            });
            if (!this.secure) {
                connector = new ServerConnector(server, h2 ? new HTTP2CServerConnectionFactory(config) : http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(serverTls);
                ssl.setIncludeProtocols(protocol);
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory(h2 ? "h2" : "http/1.1");
                SslConnectionFactory sslConnection = new SslConnectionFactory(ssl, withAlpn ? alpn.getProtocol() : "http/1.1");
                sslConnection.addBean(new org.eclipse.jetty.io.ssl.SslHandshakeListener() {
                    @Override
                    public void handshakeSucceeded(Event event) {
                        negotiatedAlpn.complete(event.getSSLEngine().getApplicationProtocol());
                        negotiatedTls.complete(event.getSSLEngine().getSession().getProtocol());
                    }
                });
                if (withAlpn) {
                    connector = new ServerConnector(server, sslConnection, alpn, h2 ? new HTTP2ServerConnectionFactory(config) : http);
                } else {
                    connector = new ServerConnector(server, sslConnection, http);
                }
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            server.addConnector(connector);
            server.setHandler(handler != null ? handler : new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException, ServletException {
                    try {
                        assertEquals(h2 ? "HTTP/2.0" : "HTTP/1.1", request.getProtocol());
                        requests.incrementAndGet();
                        if (StringUtils.startsWith(target, "/range/")) {
                            writeRangeResponse(target, request, response);
                            return;
                        }
                        if (StringUtils.equals("/response-fields", target)) {
                            response.addHeader("X-Order", "one");
                            response.addHeader("x-order", "two");
                            response.addHeader("X-ORDER", "three");
                            response.addHeader("Set-Cookie", "a=1; Expires=Wed, 09 Jun 2027 10:18:14 GMT");
                            response.addHeader("set-cookie", "b=2; Path=/");
                            response.addHeader("X-Key", "ascii");
                        }
                        if (StringUtils.equals("/request-fields", target)) {
                            response.setHeader("X-Received-Order", String.join("|", java.util.Collections.list(request.getHeaders("X-Order"))));
                            response.setHeader("X-Received-Cookie", request.getHeader("Cookie"));
                            response.setHeader("X-Received-Type", request.getContentType());
                            response.setHeader("X-Received-Host", request.getHeader("Host"));
                        }
                        if (StringUtils.equals("/options-content", target)) {
                            byte[] content = request.getInputStream().readAllBytes();
                            byte[] received = (request.getMethod() + ":" + new String(content, StandardCharsets.US_ASCII)).getBytes(StandardCharsets.US_ASCII);
                            response.setStatus(200);
                            response.setHeader("X-Received-Type", request.getContentType());
                            response.setContentLength(received.length);
                            response.getOutputStream().write(received);
                            return;
                        }
                        if (StringUtils.equals("/prepared-body", target)) {
                            byte[] content = request.getInputStream().readAllBytes();
                            byte[] received = (request.getContentLengthLong() + ":" + new String(content, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
                            response.setStatus(200);
                            response.setContentLength(received.length);
                            response.getOutputStream().write(received);
                            return;
                        }
                        if (StringUtils.equals("/multipart-buffer", target)) {
                            request.setAttribute(org.eclipse.jetty.server.Request.MULTIPART_CONFIG_ELEMENT, new MultipartConfigElement(System.getProperty("java.io.tmpdir"), 1024, 4096, 4096));
                            Collection<Part> parts = request.getParts();
                            StringBuilder received = new StringBuilder().append(parts.size());

                            try {
                                for (Part part : parts) {
                                    try (InputStream stream = part.getInputStream()) {
                                        received.append(':').append(part.getName()).append(':').append(part.getSubmittedFileName()).append(':').append(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
                                    }
                                }
                                byte[] bytes = received.toString().getBytes(StandardCharsets.UTF_8);
                                response.setStatus(200);
                                response.setContentLength(bytes.length);
                                response.getOutputStream().write(bytes);
                            } finally {
                                for (Part part : parts)
                                    part.delete();
                            }
                            return;
                        }
                        if (StringUtils.equals("CONNECT", request.getMethod())) {
                            response.setHeader("X-Wire-Authority", base.getHttpURI().getAuthority());
                            response.setStatus(403);
                            response.setContentLength(0);
                            return;
                        }

                        response.setHeader("X-Wire-Target", base.getHttpURI().getPathQuery());
                        if (StringUtils.equals("OPTIONS", request.getMethod())) {
                            response.setHeader("X-Received-Max-Forwards", request.getHeader("Max-Forwards"));
                        }
                        if (h2) {
                            response.setHeader("X-Wire-Scheme", base.getHttpURI().getScheme());
                            response.setHeader("X-Wire-Authority", base.getHttpURI().getAuthority());
                        }
                        if (StringUtils.equals("/interim", target)) {
                            for (int status : new int[] { 100, 102, 103 }) {
                                HttpFields fields = new HttpFields();
                                fields.add("x-interim", Integer.toString(status));
                                MetaData.Response interim = new MetaData.Response(h2 ? org.eclipse.jetty.http.HttpVersion.HTTP_2 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1, status, fields);
                                if (h2 && status == 103) {
                                    // Jetty 9.4's servlet transport only treats 100/102 as interim.
                                    HttpTransportOverHTTP2 transport = (HttpTransportOverHTTP2) base.getHttpChannel().getHttpTransport();
                                    FutureCallback sent = new FutureCallback();
                                    transport.getStream().headers(new HeadersFrame(transport.getStream().getId(), interim, null, false), sent);
                                    try {
                                        sent.get(5, TimeUnit.SECONDS);
                                    } catch (Exception e) {
                                        throw new IOException(e);
                                    }
                                } else {
                                    base.getHttpChannel().sendResponse(interim, null, false);
                                }
                            }
                        }
                        String output = StringUtils.equals(target, "/if-range/echo") ? request.getHeader("If-Range") : target;
                        byte[] body = output.getBytes(StandardCharsets.UTF_8);
                        response.setStatus(200);
                        response.setContentLength(body.length);
                        response.getOutputStream().write(body);
                    } catch (Throwable e) {
                        errors.add(e);
                        throw e;
                    } finally {
                        base.setHandled(true);
                    }
                }
            });
            try {
                server.start();
            } catch (Throwable e) {
                server.stop();
                throw e;
            }
        }

        private static void writeRangeResponse(String target, HttpServletRequest request, HttpServletResponse response) throws IOException {
            response.setHeader("ETag", "\"current\"");
            response.setHeader("Accept-Ranges", "bytes");
            switch (target) {
                case "/range/partial":
                    assertEquals("ByTeS=2-4", request.getHeader("Range"));
                    assertEquals("\"current\"", request.getHeader("If-Range"));
                    response.setStatus(206);
                    response.setHeader("Content-Range", "bytes 2-4/10");
                    response.setContentLength(3);
                    response.getOutputStream().write("234".getBytes(StandardCharsets.US_ASCII));
                    break;
                case "/range/changed":
                    assertEquals("bytes=2-4", request.getHeader("Range"));
                    assertEquals("\"previous\"", request.getHeader("If-Range"));
                    response.setStatus(200);
                    response.setContentLength(10);
                    response.getOutputStream().write("0123456789".getBytes(StandardCharsets.US_ASCII));
                    break;
                case "/range/cached":
                    assertEquals("bytes=2-4", request.getHeader("Range"));
                    assertEquals("W/\"current\"", request.getHeader("If-None-Match"));
                    assertEquals("Wed, 01 Jan 2020 00:00:00 GMT", request.getHeader("If-Modified-Since"));
                    response.setStatus(304);
                    break;
                case "/range/precondition":
                    assertEquals("bytes=2-4", request.getHeader("Range"));
                    assertEquals("\"previous\"", request.getHeader("If-Match"));
                    assertEquals("W/\"current\"", request.getHeader("If-None-Match"));
                    response.setStatus(412);
                    break;
                case "/range/unsatisfiable":
                    assertEquals("bytes=12-", request.getHeader("Range"));
                    response.setStatus(416);
                    response.setHeader("Content-Range", "bytes */10");
                    break;
                default:
                    throw new AssertionError("unexpected range scenario: " + target);
            }
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://127.0.0.1:" + connector.getLocalPort() + path;
        }

        @Override
        public void close() throws Exception {
            server.stop();
            assertTrue(errors.isEmpty(), errors.toString());
        }
    }

    private static final class StalledPeer implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket();
        private final boolean      tls;
        private       Socket       socket;

        private StalledPeer() throws IOException {
            this(true);
        }

        private StalledPeer(boolean tls) throws IOException {
            this.tls = tls;
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
        }

        private String url() {
            return (this.tls ? "https" : "http") + "://127.0.0.1:" + listener.getLocalPort() + "/stalled";
        }

        private void acceptRequestStart() throws IOException {
            if (this.tls) {
                this.acceptClientHello();
            } else {
                this.socket = this.listener.accept();
                this.socket.setSoTimeout(5000);
                assertNotEquals(-1, this.socket.getInputStream().read(), "the peer must receive the start of the request");
            }
        }

        private void acceptClientHello() throws IOException {
            socket = listener.accept();
            socket.setSoTimeout(5000);
            byte[] header = socket.getInputStream().readNBytes(5);
            assertEquals(5, header.length);
            assertEquals(22, header[0]);
            int length = ((header[3] & 0xff) << 8) | (header[4] & 0xff);
            assertEquals(length, socket.getInputStream().readNBytes(length).length);
        }

        private void awaitEof() throws IOException {
            // A TLS alert is permitted; completion requires actual transport closure.
            byte[] scratch = new byte[1024];
            while (socket.getInputStream().read(scratch) >= 0) {
            }
        }

        @Override
        public void close() throws IOException {
            try {
                if (socket != null) {
                    socket.close();
                }
            } finally {
                listener.close();
            }
        }
    }
}
