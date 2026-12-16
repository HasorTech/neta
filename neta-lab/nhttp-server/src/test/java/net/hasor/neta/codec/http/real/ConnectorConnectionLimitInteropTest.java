/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.*;
import net.hasor.nhttp.server.container.ConnectionManager;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0},http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ConnectorConnectionLimitInteropTest {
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

    public ConnectorConnectionLimitInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedConnectionDoesNotAffectTheOwnerAndItsSlotCanBeReused() throws Exception {
        try (Peer peer = new Peer(1)) {
            OkHttpClient owner = peer.client();
            OkHttpClient rejected = peer.client();
            assertTrue(peer.request(owner));
            assertEquals(1, peer.connections.getActiveCount());
            assertFalse(peer.request(rejected));
            assertEquals(1, peer.rejections.get());
            assertTrue(peer.request(owner));
            assertEquals(1, peer.admissions.get(), "the admitted connection was not replaced");
            assertEquals(2, peer.requests.get());

            owner.connectionPool().evictAll();
            peer.awaitActiveCount(0);

            assertTrue(peer.request(rejected));
            assertEquals(2, peer.admissions.get());
            assertEquals(3, peer.requests.get());
            rejected.connectionPool().evictAll();
            peer.awaitActiveCount(0);
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousIndependentClientsRespectTheLimit() throws Exception {
        try (Peer peer = new Peer(2)) {
            ExecutorService callers = Executors.newFixedThreadPool(8);
            try {
                for (int round = 0; round < 4; round++) {
                    List<OkHttpClient> clients = new ArrayList<>();
                    List<Future<Boolean>> attempts = new ArrayList<>();
                    CyclicBarrier ready = new CyclicBarrier(8);

                    for (int i = 0; i < 8; i++) {
                        OkHttpClient client = peer.client();
                        clients.add(client);
                        attempts.add(callers.submit(() -> {
                            ready.await(5, TimeUnit.SECONDS);
                            return peer.request(client);
                        }));
                    }
                    int admitted = 0;
                    for (Future<Boolean> attempt : attempts) {
                        if (attempt.get(5, TimeUnit.SECONDS)) {
                            admitted++;
                        }
                    }

                    assertEquals(2, admitted, "simultaneously retained successful connections");
                    assertEquals(2, peer.connections.getActiveCount());

                    for (OkHttpClient client : clients)
                        client.connectionPool().evictAll();
                    peer.awaitActiveCount(0);
                }
                assertEquals(8, peer.admissions.get());
                assertEquals(24, peer.rejections.get());
                assertEquals(8, peer.requests.get());
                peer.assertHealthy();
            } finally {
                callers.shutdownNow();
                assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idleConnectionReleasesCapacityAfterItsBudget() throws Exception {
        try (Peer peer = new Peer(1, 50)) {
            assertTrue(peer.request(peer.client()));
            peer.awaitCompleted(1);
            peer.awaitIdleEviction();

            assertTrue(peer.acceptedChannels.get(0).isClose());
            assertTrue(peer.request(peer.client()));
            peer.awaitCompleted(2);

            assertEquals(2, peer.admissions.get());
            assertEquals(0, peer.rejections.get());
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void freshConnectionKeepsItsFullIdleBudget() throws Exception {
        try (Peer peer = new Peer(1, 5000)) {
            OkHttpClient client = peer.client();
            assertTrue(peer.request(client));
            peer.awaitCompleted(1);
            awaitIdleObservation(100);
            peer.connections.evictIdle();

            assertFalse(peer.acceptedChannels.get(0).isClose(), "fresh connection was closed before its idle budget");
            assertTrue(peer.request(client));
            peer.awaitCompleted(2);

            assertEquals(1, peer.admissions.get());
            peer.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void activeRequestDefersIdleEvictionAndCompletionRestartsTheBudget() throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(1, 1000)) {
            peer.holdRequest = true;
            try {
                OkHttpClient client = peer.client();
                Future<Boolean> response = caller.submit(() -> peer.request(client));
                assertTrue(peer.requestEntered.await(5, TimeUnit.SECONDS));
                awaitIdleObservation(1250);
                peer.connections.evictIdle();

                assertEquals(1, peer.connections.getActiveCount());
                assertFalse(peer.acceptedChannels.get(0).isClose());
                assertFalse(response.isDone());
                peer.holdRequest = false;
                peer.releaseRequest.countDown();
                assertTrue(response.get(5, TimeUnit.SECONDS));
                peer.awaitCompleted(1);
                peer.connections.evictIdle();

                assertFalse(peer.acceptedChannels.get(0).isClose(), "completion did not restart the idle budget");
                assertTrue(peer.request(client));
                peer.awaitCompleted(2);

                assertEquals(1, peer.admissions.get());
                peer.assertHealthy();
            } finally {
                peer.releaseRequest.countDown();
            }
        } finally {
            caller.shutdownNow();
            assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void endingRequestInputRespectsTheResponseAndConnectionLifetime() throws Exception {
        if (this.http2) {
            verifyHttp2EndStream();
            return;
        }

        try (Peer peer = new Peer(1); Socket socket = peer.applicationSocket()) {
            peer.holdRequest = true;
            socket.getOutputStream().write("GET /probe HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
            assertTrue(peer.requestEntered.await(5, TimeUnit.SECONDS));

            socket.shutdownOutput();
            NetChannel channel = peer.acceptedChannels.get(0);
            if (StringUtils.equals(this.transport, "TLSv1.2")) {
                // TLS 1.2 must answer close_notify immediately, even with a pending response.
                assertEquals(-1, socket.getInputStream().read());
                peer.awaitActiveCount(0);
                assertTrue(channel.isClose());
                return;
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

            while (!channel.isInputClosed() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }

            assertTrue(channel.isHalfClosed(), "pending response must keep output available");
            assertFalse(channel.isOutputClosed());
            peer.holdRequest = false;
            peer.releaseRequest.countDown();
            String response = new String(socket.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
            assertTrue(StringUtils.contains(response, "HTTP/1.1 200"), response);
            assertTrue(StringUtils.endsWith(response, "available"), response);
            peer.awaitActiveCount(0);
            peer.assertHealthy();
        }
    }

    private void verifyHttp2EndStream() throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (Peer peer = new Peer(1)) {
            OkHttpClient client = peer.client();
            peer.holdRequest = true;
            Future<Boolean> pending = caller.submit(() -> peer.request(client));
            try {
                // The GET ends its stream input with END_STREAM. The connection still accepts requests.
                assertTrue(peer.requestEntered.await(5, TimeUnit.SECONDS));
                assertFalse(peer.acceptedChannels.get(0).isInputClosed());
                assertFalse(pending.isDone());
            } finally {
                peer.holdRequest = false;
                peer.releaseRequest.countDown();
            }

            assertTrue(pending.get(5, TimeUnit.SECONDS));
            assertTrue(peer.request(client));
            assertEquals(1, peer.admissions.get());
            peer.awaitCompleted(2);
            client.connectionPool().evictAll();
            peer.awaitActiveCount(0);
        } finally {
            caller.shutdownNow();
            assertTrue(caller.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void preProtocolConnectionsConsumeCapacityAndIdleEvictionReclaimsIt() throws Exception {
        verifyPreProtocolIdle(new byte[0]);
        if (!StringUtils.equals(transport, "TCP")) {
            verifyPreProtocolIdle(new byte[] { 0x16 });
        } else if (http2) {
            verifyPreProtocolIdle(new byte[] { 'P' });
        }
    }

    private void verifyPreProtocolIdle(byte[] prefix) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();

        try (Peer peer = new Peer(1, 50); Socket owner = peer.rawSocket()) {
            peer.awaitAdmission(1);
            NetChannel channel = peer.acceptedChannels.get(0);
            if (prefix.length != 0) {
                long received = channel.getRcvBytes();
                owner.getOutputStream().write(prefix);
                owner.getOutputStream().flush();
                peer.awaitReceived(channel, received);
            }

            assertEquals(1, peer.connections.getActiveCount());
            assertEquals(0, peer.requests.get());
            assertFalse(peer.request(peer.client()));
            assertEquals(1, peer.rejections.get());
            assertFalse(channel.isClose());
            peer.connections.evictIdle();
            awaitIdleObservation(200);
            peer.connections.evictIdle();
            peer.awaitActiveCount(0);

            assertTrue(channel.isClose());
            assertEquals(0, peer.requests.get());
            assertTrue(peer.request(peer.client()));
            peer.awaitCompleted(1);

            assertEquals(2, peer.admissions.get());
            peer.assertHealthy();
        }
        awaitAllocationBaseline(metric, bytes, allocations);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteRequestReleasesItsSlotAndBuffersOnPeerClose() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();

        try (Peer peer = new Peer(1)) {
            try (Socket owner = peer.applicationSocket()) {
                peer.awaitAdmission(1);
                NetChannel channel = peer.acceptedChannels.get(0);
                long received = channel.getRcvBytes();
                String prefix = http2 ? "PRI * HTTP/2.0\r\n\r\nSM\r" : "GET /probe HTTP/1.1\r\nHost: local";
                owner.getOutputStream().write(prefix.getBytes(StandardCharsets.US_ASCII));
                owner.getOutputStream().flush();
                peer.awaitReceived(channel, received);

                assertEquals(0, peer.requests.get());
                assertEquals(1, peer.connections.getActiveCount());
                assertFalse(peer.request(peer.client()));
                assertEquals(1, peer.rejections.get());
                assertFalse(channel.isClose());
            }
            peer.awaitActiveCount(0);

            assertEquals(0, peer.requests.get());
            assertTrue(peer.request(peer.client()));
            peer.awaitCompleted(1);

            assertEquals(2, peer.admissions.get());
            peer.assertHealthy();
        }
        awaitAllocationBaseline(metric, bytes, allocations);
    }

    private static void awaitAllocationBaseline(ByteBufAllocatorMetric metric, long bytes, long allocations) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && (metric.totalActiveBytes() != bytes || metric.totalActiveAllocations() != allocations))
            Thread.sleep(1);

        assertEquals(bytes, metric.totalActiveBytes(), "pre-request connections retain buffer bytes after close");
        assertEquals(allocations, metric.totalActiveAllocations(), "pre-request connections retain buffers after close");
    }

    private static void awaitIdleObservation(long millis) throws InterruptedException {
        Thread.sleep(millis);
    }

    private class Peer implements AutoCloseable, RequestDispatchCallback {
        private final    ConnectionManager            connections;
        private final    NetManager                   network;
        private final    Connector                    connector;
        private final    ExecutorService              workers          = Executors.newFixedThreadPool(2);
        private final    List<OkHttpClient>           clients          = new ArrayList<>();
        private final    CompletableFuture<Throwable> failure          = new CompletableFuture<>();
        private final    AtomicInteger                admissions       = new AtomicInteger();
        private final    AtomicInteger                rejections       = new AtomicInteger();
        private final    AtomicInteger                requests         = new AtomicInteger();
        private final    AtomicInteger                completed        = new AtomicInteger();
        private final    List<NetChannel>             acceptedChannels = new CopyOnWriteArrayList<>();
        private final    CountDownLatch               requestEntered   = new CountDownLatch(1);
        private final    CountDownLatch               releaseRequest   = new CountDownLatch(1);
        private volatile boolean                      holdRequest;
        private final    boolean                      secure           = !StringUtils.equals(transport, "TCP");

        private Peer(int limit) throws Exception {
            this(limit, 0);
        }

        private Peer(int limit, long idleMillis) throws Exception {
            this.connections = new ConnectionManager(limit, idleMillis);
            NetConfig networkConfig = new NetConfig();
            networkConfig.setIoThreads(2);
            networkConfig.setTaskThreads(2);
            this.network = new NetManager(networkConfig);
            this.connector = this.secure ? new HttpsConnector(null) : new HttpConnector(null);
            ServerConfig.Builder config = ServerConfig.builder().http2(http2).maxConnections(limit);
            if (this.secure) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(tls.server);
                ssl.setProtocols(new String[] { transport });
                config.ssl(ssl);
            }
            try {
                this.connector.start(this.network, new InetSocketAddress("127.0.0.1", 0), config.build(), this);
            } catch (Throwable e) {
                close();
                throw e;
            }
        }

        private OkHttpClient client() {
            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).callTimeout(4, TimeUnit.SECONDS).connectTimeout(3, TimeUnit.SECONDS).readTimeout(3, TimeUnit.SECONDS).protocols(http2 ? (this.secure ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.H2_PRIOR_KNOWLEDGE)) : List.of(Protocol.HTTP_1_1));
            if (this.secure) {
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build()));
            }
            OkHttpClient client = builder.build();
            this.clients.add(client);
            return client;
        }

        private Socket rawSocket() throws IOException {
            Socket socket = new Socket();
            try {
                socket.connect(this.connector.getLocalAddress(), 3000);
                socket.setSoTimeout(3000);
                return socket;
            } catch (Throwable failure) {
                socket.close();
                throw failure;
            }
        }

        private Socket applicationSocket() throws IOException {
            if (!this.secure) {
                return rawSocket();
            }

            SSLSocket socket = (SSLSocket) tls.client.getSocketFactory().createSocket();
            try {
                socket.setEnabledProtocols(new String[] { transport });
                SSLParameters parameters = socket.getSSLParameters();
                parameters.setApplicationProtocols(new String[] { http2 ? "h2" : "http/1.1" });
                socket.setSSLParameters(parameters);
                socket.connect(this.connector.getLocalAddress(), 3000);
                socket.setSoTimeout(3000);
                socket.startHandshake();

                assertEquals(transport, socket.getSession().getProtocol());
                assertEquals(http2 ? "h2" : "http/1.1", socket.getApplicationProtocol());
                return socket;
            } catch (Throwable failure) {
                socket.close();
                throw failure;
            }
        }

        private void awaitAdmission(int expected) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.admissions.get() != expected && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertEquals(expected, this.admissions.get());
        }

        private void awaitReceived(NetChannel channel, long previous) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
                // The volatile timestamp publishes the transport byte counter.
                channel.getLastRcvTime();
                if (channel.getRcvBytes() > previous) {
                    break;
                }

                Thread.sleep(1);
            }
            synchronized (channel) {
                assertTrue(channel.getRcvBytes() > previous, "socket prefix did not reach the connector");
                assertFalse(channel.isClose());
                assertEquals(0, this.requests.get());
            }
        }

        private boolean request(OkHttpClient client) throws IOException {
            String url = (this.secure ? "https" : "http") + "://localhost:" + this.connector.getLocalAddress().getPort() + "/probe";
            try (Response response = client.newCall(new Request.Builder().url(url).build()).execute()) {
                assertEquals(200, response.code());
                assertEquals(http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1, response.protocol());
                if (this.secure) {
                    assertEquals(transport, response.handshake().tlsVersion().javaName());
                }
                assertEquals("available", response.body().string());
                return true;
            } catch (IOException e) {
                for (Throwable cause = e; cause != null; cause = cause.getCause()) {
                    assertFalse(cause instanceof java.io.InterruptedIOException, "connection rejection must close, not wait for a timeout: " + e);
                }
                return false;
            }
        }

        private void awaitIdleEviction() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.connections.getActiveCount() != 0 && System.nanoTime() < deadline) {
                // A late control frame can restart the idle budget on any scan.
                this.connections.evictIdle();
                Thread.sleep(10);
            }
            assertEquals(0, this.connections.getActiveCount());
        }

        private void awaitActiveCount(int expected) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.connections.getActiveCount() != expected && System.nanoTime() < deadline)
                Thread.sleep(1);
            assertEquals(expected, this.connections.getActiveCount());
        }

        private void awaitCompleted(int expected) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (this.completed.get() != expected && System.nanoTime() < deadline)
                Thread.sleep(1);

            assertEquals(expected, this.completed.get());
            assertHealthy();
        }

        private void assertHealthy() {
            assertFalse(this.failure.isDone(), "connector worker failed: " + this.failure.getNow(null));
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
            if (this.connections.tryRegister(channel)) {
                this.acceptedChannels.add(channel);
                this.admissions.incrementAndGet();
            } else {
                this.rejections.incrementAndGet();
                channel.close();
            }
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
            this.connections.unregister(channel);
        }

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.requests.incrementAndGet();
            this.workers.execute(() -> {
                this.connections.onRequestStarted(channel);
                try {
                    if (this.holdRequest) {
                        this.requestEntered.countDown();
                        if (!this.releaseRequest.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("idle test did not release the request");
                        }
                    }
                    boolean last = false;
                    while (!last) {
                        HttpContent content = body.read(3, TimeUnit.SECONDS);
                        if (content == null) {
                            throw new IOException("missing request terminator");
                        }

                        try {
                            last = content instanceof LastHttpContent;
                        } finally {
                            content.release();
                        }
                    }
                    DefaultHttpHeaders reply = new DefaultHttpHeaders();
                    try {
                        reply.setHeader(HttpHeaderNames.CONTENT_LENGTH, "9");
                        response.sendHeaders(200, reply, false);
                    } finally {
                        reply.release();
                    }
                    response.sendContent(ByteBuf.wrap("available".getBytes(StandardCharsets.US_ASCII)), true);
                } catch (Throwable e) {
                    this.failure.complete(e);
                    channel.closeNow();
                } finally {
                    try {
                        body.close();
                        headers.release();
                        line.release();
                    } finally {
                        this.connections.onRequestCompleted(channel);
                        this.completed.incrementAndGet();
                    }
                }
            });
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            this.failure.complete(new AssertionError("unexpected WebSocket upgrade"));
        }

        @Override
        public void close() throws Exception {
            this.releaseRequest.countDown();
            try {
                for (OkHttpClient client : this.clients) {
                    client.connectionPool().evictAll();
                    client.dispatcher().executorService().shutdownNow();
                }
                this.connector.stop();
            } finally {
                try {
                    this.network.shutdown();
                } finally {
                    this.workers.shutdownNow();
                    assertTrue(this.workers.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }
    }
}
