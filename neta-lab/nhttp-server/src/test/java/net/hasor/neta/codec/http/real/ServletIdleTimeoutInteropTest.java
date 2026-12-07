/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpContext;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2StreamStatus;
import net.hasor.neta.codec.http.h2.Http2FrameStatus;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.internal.HttpCodecActivity;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletIdleTimeoutInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  boolean           http2;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            result.add(new Object[] { transport, false });
            result.add(new Object[] { transport, true });
        }

        return result;
    }

    public ServletIdleTimeoutInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void watchdogClosesIdleConnectionAndAcceptsSuccessor() throws Exception {
        try (Peer peer = new Peer(100)) {
            peer.assertResponse(peer.request("/probe"));
            peer.awaitWorker();
            assertFalse(peer.activeExchange());
            peer.awaitClosed(1);

            // A server close does not synchronously remove an HTTP/1 socket from OkHttp's pool.
            peer.client.connectionPool().evictAll();

            peer.assertResponse(peer.request("/probe"));
            assertEquals(2, peer.channels.size());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedTimeoutListenerDoesNotPreventIdleEviction() throws Exception {
        verifyIndependentIdleEviction(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void returningTimeoutListenerAllowsIdleEviction() throws Exception {
        verifyIndependentIdleEviction(false);
    }

    private void verifyIndependentIdleEviction(boolean blockingListener) throws Exception {
        TimeoutListenerGate gate = new TimeoutListenerGate();
        try (Peer peer = new Peer(100, gate)) {
            peer.workers.setMaximumPoolSize(2);
            peer.workers.setCorePoolSize(2);
            try {
                if (!blockingListener) {
                    gate.close();
                }
                Future<Response> held = peer.calls.submit(() -> peer.request("/async"));
                gate.awaitEntered();
                NetChannel active = peer.channels.get(0);
                // A separate native pool provides a genuinely idle connection, even under HTTP/2.

                ConnectionPool idlePool = new ConnectionPool();
                OkHttpClient idlePeer = peer.client.newBuilder().connectionPool(idlePool).build();

                try {
                    peer.assertResponse(idlePeer.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute());
                    peer.awaitWorker();
                    assertEquals(2, peer.channels.size());
                    NetChannel idle = peer.channels.get(1);
                    CompletableFuture<Void> closed = new CompletableFuture<>();
                    idle.onClose(channel -> closed.complete(null));
                    closed.get(4, TimeUnit.SECONDS);
                    if (blockingListener) {
                        gate.assertHeld();
                        assertFalse(active.isClose(), "active callback owner must not be evicted");
                        assertFalse(held.isDone());
                    }
                } finally {
                    idlePool.evictAll();
                }
                gate.close();
                peer.assertResponse(held.get(3, TimeUnit.SECONDS));
            } finally {
                gate.close();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedRequestIsNotIdleBeforeWorkerAdmission() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (Peer peer = new Peer(100)) {
            try {
                peer.assertResponse(peer.request("/probe"));
                CountDownLatch entered = new CountDownLatch(1);

                Future<?> occupied = peer.workers.submit(() -> {
                    entered.countDown();
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("worker gate expired");
                    }

                    return null;
                });
                assertTrue(entered.await(3, TimeUnit.SECONDS));

                Future<Response> queued = peer.calls.submit(() -> peer.request("/probe"));
                peer.awaitActiveExchange();
                Thread.sleep(1400);

                assertFalse(peer.channels.get(0).isClose());
                assertFalse(queued.isDone());
                assertTrue(peer.activeExchange());

                release.countDown();
                occupied.get(3, TimeUnit.SECONDS);

                peer.assertResponse(queued.get(3, TimeUnit.SECONDS));
                assertEquals(1, peer.channels.size());
                peer.awaitClosed(1);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asynchronousRequestSurvivesIdleBudgetUntilCompletion() throws Exception {
        try (Peer peer = new Peer(100)) {
            Future<Response> pending = peer.calls.submit(() -> peer.request("/async"));
            AsyncContext owner = peer.async.get(3, TimeUnit.SECONDS);

            try {
                peer.awaitWorker();
                Thread.sleep(1400);

                assertFalse(peer.channels.get(0).isClose());
                assertFalse(pending.isDone());
                assertTrue(peer.activeExchange());
            } finally {
                owner.complete();
            }
            peer.assertResponse(pending.get(3, TimeUnit.SECONDS));
            peer.awaitClosed(1);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void disabledTimeoutKeepsTheSameConnection() throws Exception {
        try (Peer peer = new Peer(0)) {
            peer.assertResponse(peer.request("/probe"));
            peer.awaitWorker();
            Thread.sleep(1400);

            assertFalse(peer.channels.get(0).isClose());

            peer.assertResponse(peer.request("/probe"));
            assertEquals(1, peer.channels.size());
            assertEquals(0, peer.closed.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void upgradedWebSocketIsNotSubjectToHttpIdleEviction() throws Exception {
        try (Peer peer = new Peer(100)) {
            CompletableFuture<WebSocket> opened = new CompletableFuture<>();
            CompletableFuture<String> echoed = new CompletableFuture<>();
            OkHttpClient webSocketClient = peer.client.newBuilder().protocols(List.of(Protocol.HTTP_1_1)).build();
            WebSocket socket = webSocketClient.newWebSocket(new Request.Builder().url(peer.url("/socket")).build(), new WebSocketListener() {
                @Override
                public void onOpen(WebSocket socket, Response response) {
                    assertEquals(101, response.code());
                    assertEquals(Protocol.HTTP_1_1, response.protocol());
                    if (peer.secure) {
                        assertEquals(transport, response.handshake().tlsVersion().javaName());
                    }
                    opened.complete(socket);
                }

                @Override
                public void onMessage(WebSocket socket, String text) {
                    echoed.complete(text);
                }

                @Override
                public void onFailure(WebSocket socket, Throwable failure, Response response) {
                    opened.completeExceptionally(failure);
                    echoed.completeExceptionally(failure);
                }
            });

            try {
                opened.get(3, TimeUnit.SECONDS);
                Thread.sleep(1400);
                NetChannel channel = peer.channels.get(0);
                synchronized (channel) {
                    assertFalse(channel.isClose());
                    assertTrue(channel.findProtoContext(HttpContext.class).isTransparentMode());
                }

                assertTrue(socket.send("after-idle-budget"));
                assertEquals("after-idle-budget", echoed.get(3, TimeUnit.SECONDS));
                assertEquals(0, peer.closed.get());
            } finally {
                socket.cancel();
            }
        }
    }

    private final class Peer implements AutoCloseable {
        private final ThreadPoolExecutor              workers  = (ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        private final ExecutorService                 calls    = Executors.newSingleThreadExecutor();
        private final CompletableFuture<AsyncContext> async    = new CompletableFuture<>();
        private final List<NetChannel>                channels = new CopyOnWriteArrayList<>();
        private final AtomicInteger                   closed   = new AtomicInteger();
        private final NetaHttpServer                  server   = new NetaHttpServer().executor(this.workers).http2(true);
        private final boolean                         secure   = !StringUtils.equals(transport, "TCP");
        private final Protocol                        protocol = http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
        private final OkHttpClient                    client;
        private final NetListen                       listener;

        private Peer(long timeout) throws Exception {
            this(timeout, null);
        }

        private Peer(long timeout, AsyncListener timeoutListener) throws Exception {
            this.server.addWebSocket("/socket", new WebSocketHandler() {
                @Override
                public void onMessage(WebSocketSession session, String message) {
                    try {
                        session.sendText(message);
                    } catch (IOException failure) {
                        throw new IllegalStateException(failure);
                    }
                }
            });

            this.server.connectionIdleTimeout(timeout).addListener(new ServerListener() {
                @Override
                public void onConnectionOpened(long id, SocketAddress remote) {
                    channels.add((NetChannel) server.getNetManager().findChannel(id));
                }

                @Override
                public void onConnectionClosed(long id, SocketAddress remote) {
                    closed.incrementAndGet();
                }
            }).addServlet("/*", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("available");
                }
            }).addServlet("/async", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("available");
                    AsyncContext owner = request.startAsync();
                    if (timeoutListener != null) {
                        owner.setTimeout(100);
                        owner.addListener(timeoutListener);
                    }
                    async.complete(owner);
                }
            });

            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(3, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(7, TimeUnit.SECONDS);
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(http2 ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(this.protocol));
            }

            this.client = builder.build();
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
            } catch (Throwable failure) {
                close();
                throw failure;
            }
        }

        private Response request(String path) throws IOException {
            return this.client.newCall(new Request.Builder().url(url(path)).build()).execute();
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path;
        }

        private void assertResponse(Response response) throws IOException {
            try (response) {
                assertEquals(200, response.code());
                assertEquals(this.protocol, response.protocol());
                if (this.secure) {
                    assertEquals(transport, response.handshake().tlsVersion().javaName());
                }
                assertEquals("available", response.body().string());
            }
        }

        private void awaitWorker() throws Exception {
            this.workers.submit(() -> {
            }).get(3, TimeUnit.SECONDS);
        }

        private boolean activeExchange() {
            NetChannel channel = this.channels.get(0);
            synchronized (channel) {
                Http2Context http2 = channel.findProtoContext(Http2Context.class);
                if (http2 != null) {
                    assertTrue(http2.streams().stream().noneMatch(Http2StreamStatus::isTunnelEstablished));
                    Http2FrameStatus frames = http2.frameStatus();
                    return http2.hasTrackedStreams() || HttpCodecActivity.hasPendingFrames(frames) || !frames.getDecodedMessageStreamIds().isEmpty();
                }

                HttpContext http1 = channel.findProtoContext(HttpContext.class);
                assertNotNull(http1);
                assertFalse(http1.isTransparentMode());
                return HttpCodecActivity.hasHttp1Exchange(http1);
            }
        }

        private void awaitActiveExchange() throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!activeExchange() && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertTrue(activeExchange());
        }

        private void awaitClosed(int expected) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.closed.get() < expected && System.nanoTime() < deadline)
                Thread.sleep(1);

            assertEquals(expected, this.closed.get());
            assertTrue(this.channels.get(expected - 1).isClose());
        }

        @Override
        public void close() throws Exception {
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();

            this.server.stop();
            this.calls.shutdownNow();
            this.workers.shutdownNow();

            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(this.workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
