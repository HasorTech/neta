/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.HttpClientResponse;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.client.Response;
import net.hasor.nhttp.request.ByteBufBody;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.*;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.IStream;
import org.eclipse.jetty.http2.SimpleFlowControlStrategy;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.*;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},policy={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class NhttpHttp2ResetInteropTest {
    private static SSLContext serverTls;
    private static SSLContext clientTls;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        cases.add(new Object[] { "TCP", HttpVersionPolicy.HTTP_2 });
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { tls, HttpVersionPolicy.HTTP_2 });
            cases.add(new Object[] { tls, HttpVersionPolicy.AUTO });
        }

        return cases;
    }

    private final String            transport;
    private final HttpVersionPolicy policy;

    public NhttpHttp2ResetInteropTest(String transport, HttpVersionPolicy policy) {
        this.transport = transport;
        this.policy = policy;
    }

    @BeforeAll
    public static void trustLoopbackCertificate() throws Exception {
        X509Certificate certificate;
        PrivateKey privateKey;
        try (InputStream cert = NhttpHttp2ResetInteropTest.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream key = NhttpHttp2ResetInteropTest.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            certificate = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(cert);
            String pem = new String(key.readAllBytes(), StandardCharsets.US_ASCII).replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "");
            privateKey = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(pem)));
        }
        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", privateKey, password, new X509Certificate[] { certificate });
        KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyFactory.init(keys, password);
        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", certificate);
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trust);
        serverTls = SSLContext.getInstance("TLS");
        serverTls.init(keyFactory.getKeyManagers(), trustFactory.getTrustManagers(), null);
        clientTls = SSLContext.getInstance("TLS");
        clientTls.init(null, trustFactory.getTrustManagers(), null);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientCloseSendsGoawayAfterSuccessfulReusedCalls() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            Exchange exchange = peer.open(client, null);
            peer.send(exchange, response(exchange.id(), 2, false), data(exchange.id(), "ok", true));
            assertResponse(exchange, "ok");

            Exchange following = peer.control(client);
            assertSame(exchange.stream.getSession(), following.stream.getSession());
            assertEquals(exchange.id() + 2, following.id());
            assertFalse(peer.farewells.containsKey(exchange.stream.getSession()));

            client.close();
            Session session = peer.closedSessions.poll(5, TimeUnit.SECONDS);
            assertSame(exchange.stream.getSession(), session, "client close did not finish native peer closure: " + peer.errors);
            GoAwayFrame farewell = peer.farewells.get(session);
            assertNotNull(farewell, "client closed without GOAWAY");
            assertEquals(0, farewell.getLastStreamId());
            assertEquals(0, farewell.getError());
            assertFalse(peer.shutdowns.containsKey(session), "successful close became a peer failure");
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetBeforeResponseHeadersFailsWithoutWaitingForTimeout() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            for (int error : new int[] { 0, 1, 7, 8, 0x12345678 }) {
                Exchange exchange = peer.open(client, null);
                peer.send(exchange, new ResetFrame(exchange.id(), error));
                assertFailure(exchange);
                peer.control(client);
            }
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteResponseResetIsNotReturnedAsSuccessfulPartialBody() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            for (int error : new int[] { 0, 7, 8 }) {
                Exchange exchange = peer.open(client, null);
                peer.send(exchange, response(exchange.id(), 4, false), data(exchange.id(), "bo", false), new ResetFrame(exchange.id(), error));
                assertFailure(exchange);
                peer.control(client);
            }
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedResponseHeadersFailWithoutWaitingForTimeout() throws Exception {
        this.malformed(false);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedResponseTrailersAreNotReturnedAsSuccessfulBody() throws Exception {
        this.malformed(true);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushedStreamResponseAndResetDoNotCompleteTheOriginalCall() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            for (boolean reset : new boolean[] { false, true }) {
                Exchange exchange = peer.open(client, null);
                MetaData.Request request = new MetaData.Request("GET", new HttpURI((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + peer.port + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
                FuturePromise<Stream> promise = new FuturePromise<>();
                exchange.stream.push(new PushPromiseFrame(exchange.id(), request), promise, new Stream.Listener.Adapter());
                Stream pushed = promise.get(5, TimeUnit.SECONDS);
                Exchange push = new Exchange(exchange.response, pushed, exchange.completions, exchange.completed);
                if (reset) {
                    peer.send(push, new ResetFrame(push.id(), 8));
                } else {
                    peer.send(push, response(push.id(), 6, false), data(push.id(), "pushed", true));
                }
                peer.send(exchange, response(exchange.id(), 8, false), data(exchange.id(), "original", true));
                assertResponse(exchange, "original");
                peer.control(client);
            }
        }
    }

    private void malformed(boolean trailers) throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            for (String[] invalid : new String[][] { { "connection", "close" }, { "X-invalid", "value" }, { ":status", "200" } }) {
                Exchange exchange = peer.open(client, null);
                List<Frame> frames = new ArrayList<>();
                if (trailers) {
                    frames.add(response(exchange.id(), 4, false));
                    frames.add(data(exchange.id(), "body", false));
                }
                HttpFields fields = new HttpFields();
                fields.add(new InvalidField(invalid[0], invalid[1]));
                MetaData metadata = trailers ? new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields) : new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                frames.add(new HeadersFrame(exchange.id(), metadata, null, true));
                peer.send(exchange, frames.toArray(new Frame[0]));
                assertFailure(exchange);
                peer.control(client);
            }
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncPushResponseDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(true, PrecedingResponse.PUSHED_BODY);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncPushResponseDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(false, PrecedingResponse.PUSHED_BODY);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncPushResetDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(true, PrecedingResponse.PUSHED_RESET);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncPushResetDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(false, PrecedingResponse.PUSHED_RESET);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncInformationalResponseDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(true, PrecedingResponse.INFORMATIONAL);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncInformationalResponseDoesNotCompleteOriginalCall() throws Exception {
        verifyLegacyResponse(false, PrecedingResponse.INFORMATIONAL);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void foreignOriginPushIsResetWithoutFailingOriginalCall() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            Exchange exchange = peer.open(client, null);
            ResetFrame reset = pushForeignOrigin(peer, exchange.stream);
            assertResponse(exchange, "original");
            peer.control(client);

            assertNotNull(reset, "unauthorized push was not reset");
            assertEquals(1, reset.getError());
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncForeignOriginPushIsReset() throws Exception {
        verifyLegacyForeignPush(true);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncForeignOriginPushIsReset() throws Exception {
        verifyLegacyForeignPush(false);
    }

    private void verifyLegacyForeignPush(boolean async) throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { StringUtils.equals(this.transport, "TCP") ? "TLSv1.3" : this.transport });
        HttpClientConfig config = new HttpClientConfig().ssl(ssl).timeoutMillis(10000).versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(this.policy.name()));
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            try {
                LegacyExchange exchange = peer.openLegacy(client, async, caller, null);
                ResetFrame reset = pushForeignOrigin(peer, exchange.stream);
                HttpClientResponse result = exchange.response.get(5, TimeUnit.SECONDS);
                assertEquals(200, result.statusCode());
                assertEquals("original", result.bodyText());
                assertTrue(exchange.completed.await(2, TimeUnit.SECONDS));
                assertEquals(1, exchange.completions.get());
                LegacyExchange control = peer.openLegacy(client, async, caller, null);
                peer.send(control.stream, response(control.id(), 2, false), data(control.id(), "ok", true));

                assertEquals("ok", control.response.get(5, TimeUnit.SECONDS).bodyText());
                assertNotNull(reset, "unauthorized push was not reset");
                assertEquals(1, reset.getError());
            } finally {
                caller.shutdownNow();
                assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            caller.shutdownNow();
        }
    }

    private ResetFrame pushForeignOrigin(Peer peer, Stream parent) throws Exception {
        // The cleartext address differs from the connected peer; the TLS DNS name is absent from its SANs.
        String origin = StringUtils.equals(transport, "TCP") ? "http://192.0.2.1" : "https://unauthorized.example";
        MetaData.Request request = new MetaData.Request("GET", new HttpURI(origin + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
        LinkedBlockingQueue<ResetFrame> resets = new LinkedBlockingQueue<>();
        FuturePromise<Stream> promise = new FuturePromise<>();
        parent.push(new PushPromiseFrame(parent.getId(), request), promise, new Stream.Listener.Adapter() {
            @Override
            public void onReset(Stream stream, ResetFrame frame) {
                resets.add(frame);
            }
        });
        Stream pushed = promise.get(5, TimeUnit.SECONDS);
        ResetFrame reset = resets.poll(2, TimeUnit.SECONDS);
        peer.send(parent, response(parent.getId(), 8, false), data(parent.getId(), "original", true));
        if (reset != null) {
            assertEquals(pushed.getId(), reset.getStreamId());
        }
        return reset;
    }

    private enum PrecedingResponse {
        PUSHED_BODY,
        PUSHED_RESET,
        INFORMATIONAL
    }

    private enum FailedResponse {
        RESET_BEFORE_HEADERS,
        RESET_DURING_BODY,
        INVALID_HEADERS,
        INVALID_TRAILERS
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncOriginalResetFailsWithoutTimeout() throws Exception {
        verifyLegacyFailure(true, FailedResponse.RESET_BEFORE_HEADERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncOriginalResetFailsWithoutTimeout() throws Exception {
        verifyLegacyFailure(false, FailedResponse.RESET_BEFORE_HEADERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncPartialBodyResetIsNotSuccessful() throws Exception {
        verifyLegacyFailure(true, FailedResponse.RESET_DURING_BODY);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncPartialBodyResetIsNotSuccessful() throws Exception {
        verifyLegacyFailure(false, FailedResponse.RESET_DURING_BODY);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncInvalidHeadersFailWithoutTimeout() throws Exception {
        verifyLegacyFailure(true, FailedResponse.INVALID_HEADERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncInvalidHeadersFailWithoutTimeout() throws Exception {
        verifyLegacyFailure(false, FailedResponse.INVALID_HEADERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncInvalidTrailersAreNotSuccessful() throws Exception {
        verifyLegacyFailure(true, FailedResponse.INVALID_TRAILERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncInvalidTrailersAreNotSuccessful() throws Exception {
        verifyLegacyFailure(false, FailedResponse.INVALID_TRAILERS);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyAsyncCompleteResponseSurvivesNoErrorReset() throws Exception {
        verifyLegacyCompleteResponse(true);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacySyncCompleteResponseSurvivesNoErrorReset() throws Exception {
        verifyLegacyCompleteResponse(false);
    }

    private void verifyLegacyCompleteResponse(boolean async) throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { StringUtils.equals(this.transport, "TCP") ? "TLSv1.3" : this.transport });
        HttpClientConfig config = new HttpClientConfig().ssl(ssl).timeoutMillis(10000).versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(this.policy.name()));
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            try {
                for (String body : new String[] { "", "complete response" }) {
                    ByteBuf upload = ByteBuf.wrap(new byte[131091]);
                    LegacyExchange exchange = peer.openLegacy(client, async, caller, ByteBufBody.builder().byteBuf(upload).build());
                    AtomicInteger uploaded = (AtomicInteger) exchange.stream.getAttribute("uploaded");
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

                    while (uploaded.get() < 65535 && System.nanoTime() < deadline)
                        Thread.sleep(1);
                    assertEquals(65535, uploaded.get(), "upload must exhaust the withheld window");
                    List<Frame> frames = new ArrayList<>();
                    frames.add(response(exchange.id(), body.length(), StringUtils.isEmpty(body)));
                    for (int i = 0; i < body.length(); i++) {
                        frames.add(data(exchange.id(), body.substring(i, i + 1), i + 1 == body.length()));
                    }
                    frames.add(new ResetFrame(exchange.id(), 0));
                    peer.send(exchange.stream, frames.toArray(new Frame[0]));
                    HttpClientResponse result = exchange.response.get(5, TimeUnit.SECONDS);
                    assertEquals(200, result.statusCode());
                    assertEquals(body, result.bodyText());
                    assertTrue(exchange.completed.await(2, TimeUnit.SECONDS));
                    assertEquals(1, exchange.completions.get());
                    assertEquals(0, upload.refCnt());
                    assertEquals(65535, uploaded.get(), "held upload must not finish");
                    peer.releaseHeldReads();
                    LegacyExchange control = peer.openLegacy(client, async, caller, null);
                    peer.send(control.stream, response(control.id(), 2, false), data(control.id(), "ok", true));
                    assertEquals("ok", control.response.get(5, TimeUnit.SECONDS).bodyText());
                }
            } finally {
                caller.shutdownNow();
                assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            caller.shutdownNow();
        }
    }

    private void verifyLegacyFailure(boolean async, FailedResponse failure) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { StringUtils.equals(this.transport, "TCP") ? "TLSv1.3" : this.transport });
        HttpClientConfig config = new HttpClientConfig().ssl(ssl).timeoutMillis(10000).versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(this.policy.name()));
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            try {
                for (int code : new int[] { 0, 8 }) {
                    LegacyExchange exchange = peer.openLegacy(client, async, caller, null);
                    List<Frame> frames = new ArrayList<>();
                    if (failure == FailedResponse.RESET_DURING_BODY || failure == FailedResponse.INVALID_TRAILERS) {
                        frames.add(response(exchange.id(), 4, false));
                        frames.add(data(exchange.id(), failure == FailedResponse.INVALID_TRAILERS ? "body" : "bo", false));
                    }
                    if (failure == FailedResponse.RESET_BEFORE_HEADERS || failure == FailedResponse.RESET_DURING_BODY) {
                        frames.add(new ResetFrame(exchange.id(), code));
                    } else {
                        HttpFields fields = new HttpFields();
                        fields.add(new InvalidField("connection", "close"));
                        MetaData metadata = failure == FailedResponse.INVALID_TRAILERS ? new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields) : new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields);
                        frames.add(new HeadersFrame(exchange.id(), metadata, null, true));
                    }
                    peer.send(exchange.stream, frames.toArray(new Frame[0]));
                    ExecutionException rejected = assertThrows(ExecutionException.class, () -> exchange.response.get(2, TimeUnit.SECONDS));
                    Throwable cause = rejected.getCause();
                    assertInstanceOf(IOException.class, cause, cause.toString());
                    assertFalse(StringUtils.lowerCase(cause.getMessage(), Locale.ROOT).contains("timed out"), cause.toString());
                    assertTrue(cause.getMessage().contains("HTTP/2"), cause.toString());
                    assertTrue(exchange.completed.await(2, TimeUnit.SECONDS));
                    assertEquals(1, exchange.completions.get());
                    LegacyExchange control = peer.openLegacy(client, async, caller, null);
                    peer.send(control.stream, response(control.id(), 2, false), data(control.id(), "ok", true));
                    HttpClientResponse result = control.response.get(5, TimeUnit.SECONDS);
                    assertEquals(200, result.statusCode());
                    assertEquals("ok", result.bodyText());
                }
            } finally {
                caller.shutdownNow();
                assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            caller.shutdownNow();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while ((metric.totalActiveAllocations() != allocations || metric.totalActiveBytes() != bytes) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }

        assertEquals(allocations, metric.totalActiveAllocations(), "failed response buffers must be released");
        assertEquals(bytes, metric.totalActiveBytes(), "failed response bytes must be released");
    }

    private void verifyLegacyResponse(boolean async, PrecedingResponse preceding) throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { StringUtils.equals(this.transport, "TCP") ? "TLSv1.3" : this.transport });
        HttpClientConfig config = new HttpClientConfig().ssl(ssl).timeoutMillis(10000).versionPolicy(net.hasor.neta.http.client.HttpVersionPolicy.valueOf(this.policy.name()));
        try (Peer peer = new Peer(); NetaHttpClient client = new NetaHttpClient(config)) {
            for (boolean control : new boolean[] { false, true }) {
                Request request = new Request.Builder().url((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + peer.port + "/audit").get().build();
                Future<HttpClientResponse> pending;
                if (async) {
                    pending = client.executeAsync(request);
                } else {
                    BasicFuture<HttpClientResponse> blocking = new BasicFuture<>();
                    caller.execute(() -> {
                        try {
                            blocking.completed(client.execute(request));
                        } catch (Throwable failure) {
                            blocking.failed(failure);
                        }
                    });
                    pending = blocking;
                }
                AtomicInteger completions = new AtomicInteger();
                CountDownLatch completed = new CountDownLatch(1);
                pending.onFinal(done -> {
                    completions.incrementAndGet();
                    completed.countDown();
                });
                Stream original = peer.opened.poll(5, TimeUnit.SECONDS);
                assertNotNull(original, peer.errors.toString());
                peer.track(original, pending);
                if (!control && preceding != PrecedingResponse.INFORMATIONAL) {
                    MetaData.Request promised = new MetaData.Request("GET", new HttpURI((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + peer.port + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
                    FuturePromise<Stream> promise = new FuturePromise<>();
                    original.push(new PushPromiseFrame(original.getId(), promised), promise, new Stream.Listener.Adapter());
                    Stream pushed = promise.get(5, TimeUnit.SECONDS);
                    if (preceding == PrecedingResponse.PUSHED_RESET) {
                        peer.send(pushed, new ResetFrame(pushed.getId(), 8));
                    } else {
                        peer.send(pushed, response(pushed.getId(), 6, false), data(pushed.getId(), "pushed", true));
                    }
                }
                if (!control && preceding == PrecedingResponse.INFORMATIONAL) {
                    peer.send(original, new HeadersFrame(original.getId(), new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 100, new HttpFields()), null, false), new HeadersFrame(original.getId(), new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 103, new HttpFields()), null, false), response(original.getId(), 8, false), data(original.getId(), "original", true));
                } else {
                    peer.send(original, response(original.getId(), 8, false), data(original.getId(), "original", true));
                }
                HttpClientResponse result = pending.get(5, TimeUnit.SECONDS);
                assertEquals(HttpVersion.HTTP_2_0, result.version());
                assertEquals(200, result.statusCode());
                assertEquals("original", result.bodyText());
                assertTrue(completed.await(5, TimeUnit.SECONDS));
                assertEquals(1, completions.get());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            }
        } finally {
            caller.shutdownNow();
            assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeResponseSurvivesNoErrorResetWhileUploadIsBlocked() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            for (String body : new String[] { "", "complete response" }) {
                ByteBuf upload = ByteBuf.wrap(new byte[131091]);
                Exchange exchange = peer.open(client, ByteBufBody.builder().byteBuf(upload).build());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                AtomicInteger uploaded = (AtomicInteger) exchange.stream.getAttribute("uploaded");

                while (uploaded.get() < 65535 && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertEquals(65535, uploaded.get(), "upload must exhaust the withheld window");
                List<Frame> frames = new ArrayList<>();
                frames.add(response(exchange.id(), body.length(), StringUtils.isEmpty(body)));
                for (int i = 0; i < body.length(); i++) {
                    frames.add(data(exchange.id(), body.substring(i, i + 1), i + 1 == body.length()));
                }
                frames.add(new ResetFrame(exchange.id(), 0));
                peer.send(exchange, frames.toArray(new Frame[0]));

                assertResponse(exchange, body);
                assertEquals(0, upload.refCnt());
                assertEquals(65535, uploaded.get(), "held upload must not finish");
                peer.releaseHeldReads();
                peer.control(client);
            }
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeResponseWithFragmentedTrailersSurvivesNoErrorReset() throws Exception {
        try (Peer peer = new Peer(8); HttpClient client = this.client()) {
            ByteBuf upload = ByteBuf.wrap(new byte[131091]);
            Exchange exchange = peer.open(client, ByteBufBody.builder().byteBuf(upload).build());
            AtomicInteger uploaded = (AtomicInteger) exchange.stream.getAttribute("uploaded");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (uploaded.get() < 65535 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(65535, uploaded.get(), "upload must exhaust the withheld window");

            String body = "complete response";
            peer.send(exchange, response(exchange.id(), body.length(), false), data(exchange.id(), body, false));
            Exchange sibling = peer.control(client);
            assertSame(exchange.stream.getSession(), sibling.stream.getSession());
            assertFalse(exchange.response.isDone(), "the DATA body arrived without END_STREAM");

            // The Jetty encoder splits this field block into HEADERS and CONTINUATION frames.
            HttpFields fields = new HttpFields();
            fields.put("X-Completed-Report", "The full report is available for this request");
            MetaData trailers = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            peer.send(exchange, new HeadersFrame(exchange.id(), trailers, null, true), new ResetFrame(exchange.id(), (int) Http2ErrorCode.NO_ERROR));

            assertResponse(exchange, body);
            assertEquals(0, upload.refCnt());
            assertEquals(65535, uploaded.get(), "held upload must not finish");
            peer.releaseHeldReads();
            Exchange next = peer.control(client);
            assertSame(exchange.stream.getSession(), next.stream.getSession());
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellingAWindowBlockedUploadReleasesBodyAndPreservesTheNextCall() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            ByteBuf upload = ByteBuf.wrap(new byte[131091]);
            Exchange exchange = peer.open(client, ByteBufBody.builder().byteBuf(upload).build());
            AtomicInteger uploaded = (AtomicInteger) exchange.stream.getAttribute("uploaded");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (uploaded.get() < 65535 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(65535, uploaded.get(), "the peer holds the rest of the upload behind its flow-control window");

            assertTrue(exchange.response.cancel());
            assertTrue(exchange.completed.await(5, TimeUnit.SECONDS));
            assertTrue(exchange.response.isCancelled());
            assertEquals(1, exchange.completions.get());
            ResetFrame reset = peer.resets.poll(5, TimeUnit.SECONDS);
            assertNotNull(reset, "cancelled upload did not reset its stream");
            assertEquals(exchange.id(), reset.getStreamId());
            assertEquals(Http2ErrorCode.CANCEL, reset.getError());
            assertEquals(65535, uploaded.get());

            peer.releaseHeldReads();
            Exchange following = peer.control(client);
            assertSame(exchange.stream.getSession(), following.stream.getSession());
            assertEquals(0, upload.refCnt(), "cancelled upload must release the retained body");
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void earlyFinalResponseReleasesBlockedUploadOnTheSharedConnection() throws Exception {
        try (Peer peer = new Peer(); HttpClient client = this.client()) {
            ByteBuf upload = ByteBuf.wrap(new byte[131091]);
            Exchange exchange = peer.open(client, ByteBufBody.builder().byteBuf(upload).build());
            AtomicInteger uploaded = (AtomicInteger) exchange.stream.getAttribute("uploaded");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (uploaded.get() < 65535 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(65535, uploaded.get());

            peer.send(exchange, response(exchange.id(), 2, false), data(exchange.id(), "ok", true));
            assertResponse(exchange, "ok");
            ResetFrame reset = peer.resets.poll(5, TimeUnit.SECONDS);
            assertNotNull(reset, "the client left the upload blocked after completing the response");
            assertEquals(exchange.id(), reset.getStreamId());
            assertEquals(Http2ErrorCode.CANCEL, reset.getError());

            peer.releaseHeldReads();
            Exchange following = peer.control(client);
            assertSame(exchange.stream.getSession(), following.stream.getSession());
            assertEquals(65535, uploaded.get());
            assertEquals(0, upload.refCnt());
        }
    }

    private HttpClient client() {
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(clientTls);
        ssl.setProtocols(new String[] { StringUtils.equals(this.transport, "TCP") ? "TLSv1.3" : this.transport });
        return HttpClient.newBuilder().versionPolicy(this.policy).ssl(ssl).connectTimeout(10000).readTimeout(30000).writeTimeout(30000).callTimeout(30000).build();
    }

    private static void assertFailure(Exchange exchange) throws Exception {
        try {
            Response response = exchange.response.get(5, TimeUnit.SECONDS);
            fail("accepted failed response: " + response.statusCode() + " / " + response.bodyText());
        } catch (ExecutionException failure) {
            assertInstanceOf(IOException.class, failure.getCause(), failure.toString());
            assertFalse(failure.getCause().getMessage().contains("timed out"), failure.toString());
            assertTrue(failure.getCause().getMessage().contains("HTTP/2"), failure.toString());
        }
        assertTrue(exchange.completed.await(5, TimeUnit.SECONDS));
        assertEquals(1, exchange.completions.get());
    }

    private static void assertResponse(Exchange exchange, String body) throws Exception {
        Response response = exchange.response.get(5, TimeUnit.SECONDS);
        assertEquals(HttpVersion.HTTP_2_0, response.version());
        assertEquals(200, response.statusCode());
        assertEquals(body, response.bodyText());
        assertTrue(exchange.completed.await(5, TimeUnit.SECONDS));
        assertEquals(1, exchange.completions.get());
    }

    private static HeadersFrame response(int stream, int length, boolean end) {
        HttpFields headers = new HttpFields();
        headers.put(HttpHeader.CONTENT_LENGTH, Integer.toString(length));
        return new HeadersFrame(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, headers), null, end);
    }

    private static DataFrame data(int stream, String body, boolean end) {
        return new DataFrame(stream, ByteBuffer.wrap(body.getBytes(StandardCharsets.US_ASCII)), end);
    }

    private static final class InvalidField extends PreEncodedHttpField {
        private final byte[] name;
        private final byte[] value;

        private InvalidField(String name, String value) {
            super(HttpHeader.CONTENT_TYPE, "application/octet-stream");
            this.name = name.getBytes(StandardCharsets.US_ASCII);
            this.value = value.getBytes(StandardCharsets.US_ASCII);
        }

        @Override
        public void putTo(ByteBuffer buffer, org.eclipse.jetty.http.HttpVersion version) {
            assertEquals(org.eclipse.jetty.http.HttpVersion.HTTP_2, version);
            buffer.put((byte) 0).put((byte) this.name.length).put(this.name).put((byte) this.value.length).put(this.value);
        }
    }

    private static final class Exchange {
        private final Future<Response> response;
        private final Stream stream;
        private final AtomicInteger completions;
        private final CountDownLatch completed;

        private Exchange(Future<Response> response, Stream stream, AtomicInteger completions, CountDownLatch completed) {
            this.response = response;
            this.stream = stream;
            this.completions = completions;
            this.completed = completed;
        }

        private int id() {
            return this.stream.getId();
        }

        public Future<Response> getResponse() {
            return this.response;
        }

        public Stream getStream() {
            return this.stream;
        }

        public AtomicInteger getCompletions() {
            return this.completions;
        }

        public CountDownLatch getCompleted() {
            return this.completed;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Exchange other
                && java.util.Objects.equals(this.response, other.response)
                && java.util.Objects.equals(this.stream, other.stream)
                && java.util.Objects.equals(this.completions, other.completions)
                && java.util.Objects.equals(this.completed, other.completed);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.response);
            hash = 31 * hash + java.util.Objects.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.completions);
            hash = 31 * hash + java.util.Objects.hashCode(this.completed);
            return hash;
        }

        @Override
        public String toString() {
            return "Exchange[response=" + this.response + ", stream=" + this.stream + ", completions=" + this.completions + ", completed=" + this.completed + "]";
        }
    }

    private static final class LegacyExchange {
        final Future<HttpClientResponse> response;
        final Stream                     stream;
        final AtomicInteger              completions = new AtomicInteger();
        final CountDownLatch             completed   = new CountDownLatch(1);

        private LegacyExchange(Future<HttpClientResponse> response, Stream stream) {
            this.response = response;
            this.stream = stream;
            response.onFinal(done -> {
                completions.incrementAndGet();
                completed.countDown();
            });
        }

        private int id() {
            return this.stream.getId();
        }
    }

    private final class Peer implements AutoCloseable {
        final Server                          server         = new Server();
        final Queue<Throwable>                errors         = new ConcurrentLinkedQueue<>();
        final LinkedBlockingQueue<Stream>     opened         = new LinkedBlockingQueue<>();
        final Queue<Callback>                 heldReads      = new ConcurrentLinkedQueue<>();
        final Map<Session, Queue<Future<?>>>  calls          = new ConcurrentHashMap<>();
        final LinkedBlockingQueue<ResetFrame> resets         = new LinkedBlockingQueue<>();
        final Map<Session, Throwable>         shutdowns      = new ConcurrentHashMap<>();
        final Map<Session, GoAwayFrame>       farewells      = new ConcurrentHashMap<>();
        final LinkedBlockingQueue<Session>    closedSessions = new LinkedBlockingQueue<>();
        final int                             port;

        private Peer() throws Exception {
            this(0);
        }

        private Peer(int maxHeaderFragment) throws Exception {
            RawHTTP2ServerConnectionFactory http = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
                @Override
                public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                    try {
                        assertInstanceOf(MetaData.Request.class, frame.getMetaData());
                        assertEquals("/audit", ((MetaData.Request) frame.getMetaData()).getURI().getPath());
                        if (!StringUtils.equals(transport, "TCP")) {
                            SslConnection.DecryptedEndPoint endpoint = (SslConnection.DecryptedEndPoint) ((HTTP2Session) stream.getSession()).getEndPoint();
                            assertEquals(transport, endpoint.getSslConnection().getSSLEngine().getSession().getProtocol());
                            assertEquals("h2", endpoint.getSslConnection().getSSLEngine().getApplicationProtocol());
                        }
                        stream.setAttribute("uploaded", new AtomicInteger());
                        opened.add(stream);
                    } catch (Throwable failure) {
                        errors.add(failure);
                    }
                    return new Stream.Listener.Adapter() {
                        @Override
                        public void onData(Stream stream, DataFrame frame, Callback callback) {
                            ((AtomicInteger) stream.getAttribute("uploaded")).addAndGet(frame.getData().remaining());
                            heldReads.add(callback);
                        }

                        @Override
                        public void onReset(Stream stream, ResetFrame frame, Callback callback) {
                            resets.add(frame);
                            callback.succeeded();
                        }
                    };
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    if (failure instanceof ClosedChannelException) {
                        shutdowns.put(session, failure);
                    } else {
                        errors.add(failure);
                    }
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    farewells.put(session, frame);
                    if (frame.getError() != 0) {
                        errors.add(new AssertionError("Unexpected GOAWAY " + frame));
                    }
                }

                @Override
                public void onClose(Session session, GoAwayFrame frame) {
                    closedSessions.add(session);
                }
            });
            http.setFlowControlStrategyFactory(SimpleFlowControlStrategy::new);
            http.setInitialSessionRecvWindow(65535);
            http.setInitialStreamRecvWindow(65535);
            http.setMaxHeaderBlockFragment(maxHeaderFragment);
            ServerConnector connector;
            if (StringUtils.equals(transport, "TCP")) {
                connector = new ServerConnector(this.server, http);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(serverTls);
                ssl.setIncludeProtocols(transport);
                ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http);
            }
            connector.setHost("127.0.0.1");
            connector.setPort(0);
            this.server.addConnector(connector);
            try {
                this.server.start();
                this.port = connector.getLocalPort();
            } catch (Exception failure) {
                this.server.stop();
                throw failure;
            }
        }

        private Exchange open(HttpClient client, ContentBody body) throws Exception {
            Request.Builder request = new Request.Builder().url((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + this.port + "/audit");
            if (body == null) {
                request.get();
            } else {
                request.post(body);
            }
            AtomicInteger completions = new AtomicInteger();
            CountDownLatch completed = new CountDownLatch(1);
            Future<Response> response = client.newCall(request.build()).executeAsync();
            response.onFinal(done -> {
                completions.incrementAndGet();
                completed.countDown();
            });
            Stream stream = this.opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(stream, this.errors.toString());
            this.track(stream, response);
            return new Exchange(response, stream, completions, completed);
        }

        private void send(Exchange exchange, Frame... frames) throws Exception {
            this.send(exchange.stream, frames);
        }

        private LegacyExchange openLegacy(NetaHttpClient client, boolean async, ExecutorService caller, ContentBody body) throws Exception {
            Request.Builder request = new Request.Builder().url((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + this.port + "/audit");
            if (body == null) {
                request.get();
            } else {
                request.post(body);
            }
            Future<HttpClientResponse> pending;
            if (async) {
                pending = client.executeAsync(request.build());
            } else {
                BasicFuture<HttpClientResponse> blocking = new BasicFuture<>();
                caller.execute(() -> {
                    try {
                        blocking.completed(client.execute(request.build()));
                    } catch (Throwable failure) {
                        blocking.failed(failure);
                    }
                });
                pending = blocking;
            }
            Stream stream = this.opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(stream, this.errors.toString());
            this.track(stream, pending);
            return new LegacyExchange(pending, stream);
        }

        private void send(Stream stream, Frame... frames) throws Exception {
            CompletableFuture<Void> written = new CompletableFuture<>();
            ((HTTP2Session) stream.getSession()).frames((IStream) stream, Arrays.asList(frames), Callback.from(() -> written.complete(null), failure -> {
                this.errors.add(failure);
                written.completeExceptionally(failure);
            }));
            written.get(5, TimeUnit.SECONDS);
        }

        private void track(Stream stream, Future<?> response) {
            this.calls.computeIfAbsent(stream.getSession(), ignored -> new ConcurrentLinkedQueue<>()).add(response);
        }

        private Exchange control(HttpClient client) throws Exception {
            Exchange exchange = this.open(client, null);
            this.send(exchange, response(exchange.id(), 2, false), data(exchange.id(), "ok", true));

            assertResponse(exchange, "ok");
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            return exchange;
        }

        private void releaseHeldReads() {
            Callback callback;
            while ((callback = this.heldReads.poll()) != null) {
                callback.succeeded();
            }
        }

        @Override
        public void close() throws Exception {
            this.releaseHeldReads();
            this.server.stop();
            this.server.join();
            this.shutdowns.forEach((session, failure) -> {
                Queue<Future<?>> calls = this.calls.get(session);
                if (calls == null || calls.stream().anyMatch(call -> !call.isDone())) {
                    this.errors.add(failure);
                }
            });
            if (!this.errors.isEmpty()) {
                AssertionError failure = new AssertionError("Peer errors: " + this.errors);
                this.errors.forEach(failure::addSuppressed);
                throw failure;
            }
        }
    }
}
