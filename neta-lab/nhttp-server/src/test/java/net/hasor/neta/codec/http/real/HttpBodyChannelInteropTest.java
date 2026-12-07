/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.transport.tcp.TcpChannel;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.*;
import okhttp3.*;
import okio.BufferedSink;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Isolated("Observes the JVM mapped-buffer pool")
@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpBodyChannelInteropTest {
    private static final byte[]            PAYLOAD = new byte[1024 * 1024];
    private static       ServletInteropTls tls;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    private final String  transport;
    private final boolean http2;

    public HttpBodyChannelInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void preparePayloadAndTrust() throws Exception {
        tls = ServletInteropTls.create();
        for (int i = 0; i < PAYLOAD.length; i++) {
            PAYLOAD[i] = (byte) (i * 31 + 7);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void oneMiBBodyCrossesABoundedConsumerQueueWithoutTruncation() throws Exception {
        try (Peer peer = new Peer()) {
            Request request = new Request.Builder().url(peer.url("/upload")).post(RequestBody.create(PAYLOAD, MediaType.parse("application/octet-stream"))).build();
            try (Response response = peer.client.newCall(request).execute()) {
                assertEquals(200, response.code());
                assertEquals(peer.protocol, response.protocol());
                String expected = PAYLOAD.length + ":" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PAYLOAD));
                assertEquals(expected, response.body().string());
            }
            Observation observed = peer.outcome.get(3, TimeUnit.SECONDS);
            assertTrue(observed.complete);
            assertEquals(PAYLOAD.length, observed.bytes);
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseRetainsNativeReadStorageUntilItsCallbackReturns() throws Exception {
        verifyNativeReadLifetime(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resumedNativeReadPreservesTheIndependentPeersExactBody() throws Exception {
        verifyNativeReadLifetime(false);
    }

    private void verifyNativeReadLifetime(boolean close) throws Exception {
        NativeReadGate allocator = new NativeReadGate();
        NetChannel observed;
        NetChannel survivor;

        try (Peer peer = new Peer(false, allocator)) {
            try {
                peer.probeAvailable();
                NetChannel channel = peer.requestChannel.get();
                assertNotNull(channel);
                awaitPendingWrites(channel);
                observed = channel;
                long readyCapacity = allocator.assertReady(channel, this.transport);
                int allocated = allocator.rawBuffers.size();
                Call call = peer.client.newCall(new Request.Builder().url(peer.url("/upload")).post(RequestBody.create(PAYLOAD, MediaType.parse("application/octet-stream"))).build());
                Future<String> answer = peer.calls.submit(() -> {
                    try (Response response = call.execute()) {
                        assertEquals(200, response.code());
                        assertEquals(peer.protocol, response.protocol());
                        return response.body().string();
                    }
                });

                try {
                    assertTrue(allocator.copying.await(3, TimeUnit.SECONDS), "native receive copy did not reach the gate");
                    assertEquals(2, peer.connections.size());
                    assertSame(peer.connections.get(0), peer.connections.get(1), "a new connection bypassed the observed native buffer");
                    assertFalse(channel.isClose());
                    allocator.awaitCapacity(readyCapacity, "receive callback blocked before close");
                    assertThrows(TimeoutException.class, () -> answer.get(100, TimeUnit.MILLISECONDS));
                    if (close) {
                        channel.closeNow();
                        assertTrue(channel.isClose());
                        // The blocked callback still owns the receive swap after send/TLS cleanup.
                        int receiveCapacity = ((TcpSoConfig) channel.getConfig()).getSwapRcvBuf();
                        allocator.awaitCapacity(receiveCapacity, "closed with receive callback blocked");
                        allocator.resume.countDown();
                        ExecutionException failure = assertThrows(ExecutionException.class, () -> answer.get(5, TimeUnit.SECONDS));
                        assertInstanceOf(IOException.class, failure.getCause(), failure.getCause().toString());
                        allocator.awaitCapacity(0, "receive callback returned");
                    } else {
                        allocator.resume.countDown();
                        String expected = PAYLOAD.length + ":" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PAYLOAD));
                        assertEquals(expected, answer.get(5, TimeUnit.SECONDS));
                        Observation received = peer.outcome.get(3, TimeUnit.SECONDS);
                        assertTrue(received.complete);
                        assertEquals(PAYLOAD.length, received.bytes);
                        assertFalse(channel.isClose());
                        assertEquals(allocated, allocator.rawBuffers.size(), "upload replaced raw transport storage");
                        allocator.awaitCapacity(readyCapacity, "receive callback resumed");
                    }
                    peer.probeAvailable();
                    if (close) {
                        assertNotSame(channel, peer.requestChannel.get(), "successor used the closed server channel");
                        assertNotSame(peer.connections.get(0), peer.connections.get(peer.connections.size() - 1));
                    } else {
                        assertEquals(3, peer.connections.size());
                        assertSame(channel, peer.requestChannel.get());
                        assertSame(peer.connections.get(0), peer.connections.get(2));
                    }

                    survivor = peer.requestChannel.get();
                    // Drain the pending read while the socket is open. A failed read on a closed JDK socket may retain its wrapper.
                    awaitPendingWrites(survivor);
                    survivor.shutdownInput().get(3, TimeUnit.SECONDS);
                } finally {
                    allocator.resume.countDown();
                    call.cancel();
                }
            } finally {
                allocator.resume.countDown();
            }
        }

        assertTrue(observed.isClose());
        allocator.awaitCapacity(0, "connector stopped");
        try {
            allocator.awaitDetachedWrappers();
        } finally {
            Reference.reachabilityFence(observed);
            Reference.reachabilityFence(survivor);
        }
        assertEquals(0, allocator.metric().totalActiveAllocations());
        assertEquals(0, allocator.metric().totalActiveBytes());
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCancellationWakesTheBodyReaderAndHttp2KeepsItsConnection() throws Exception {
        verifyPeerCancellation(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingCancellationCallbackStillWakesTheReaderAndPreservesOtherStreams() throws Exception {
        verifyPeerCancellation(true);
    }

    private void verifyPeerCancellation(boolean failCancellation) throws Exception {
        CountDownLatch releaseWriter = new CountDownLatch(1);

        try (Peer peer = new Peer(failCancellation)) {
            RequestBody body = new RequestBody() {
                @Override
                public MediaType contentType() {
                    return MediaType.parse("application/octet-stream");
                }

                @Override
                public long contentLength() {
                    return PAYLOAD.length;
                }

                @Override
                public void writeTo(BufferedSink sink) throws IOException {
                    sink.write(PAYLOAD, 0, 4096);
                    sink.flush();
                    try {
                        if (!releaseWriter.await(10, TimeUnit.SECONDS)) {
                            throw new IOException("test writer was not released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
            };
            Call call = peer.client.newCall(new Request.Builder().url(peer.url("/cancel")).post(body).build());
            Future<IOException> failed = peer.calls.submit(() -> {
                try (Response response = call.execute()) {
                    response.body().string();
                    return null;
                } catch (IOException e) {
                    return e;
                }
            });

            try {
                assertTrue(peer.firstChunk.await(5, TimeUnit.SECONDS));
                awaitWaiting(peer.reader);
                if (failCancellation && !this.http2) {
                    // A truncated HTTP/1 body can produce a 400 response before the peer FIN reaches the container.
                    // Local abort deterministically exercises the container cancellation callback.
                    peer.requestChannel.get().closeNow();

                    assertTrue(peer.cancelled.await(3, TimeUnit.SECONDS));
                }
                call.cancel();
                releaseWriter.countDown();
                Observation observed = peer.outcome.get(3, TimeUnit.SECONDS);
                assertFalse(observed.complete, "cancelled input must not appear complete");
                if (failCancellation) {
                    assertTrue(peer.cancelled.await(3, TimeUnit.SECONDS), "cancellation callback was not exercised");
                    assertEquals(1, peer.cancellations.get());
                }
                assertTrue(observed.bytes > 0 && observed.bytes < PAYLOAD.length);
                if (observed.failure != null) {
                    assertFalse(this.http2, "HTTP/2 cancellation is a stream reset, not HTTP/1 EOF");
                    assertEquals(400, observed.failure.status().code(), "cancellation must not hide overload or another rejection");
                }
                assertNotNull(failed.get(3, TimeUnit.SECONDS));
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals("0:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest()), response.body().string());
                }

                if (this.http2) {
                    assertEquals(2, peer.connections.size());
                    assertSame(peer.connections.get(0), peer.connections.get(1), "RST_STREAM must not terminate another request's connection");
                }
            } finally {
                call.cancel();
                releaseWriter.countDown();
            }
        } finally {
            releaseWriter.countDown();
        }
    }

    private static void awaitPendingWrites(NetChannel channel) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (channel.getPendingSendBytes() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(0, channel.getPendingSendBytes(), "warmup response still owns an in-flight write");
    }

    private final class Peer implements AutoCloseable, RequestDispatchCallback {
        private final NetManager                         manager;
        private final ExecutorService                    consumers      = Executors.newCachedThreadPool();
        private final ExecutorService                    calls          = Executors.newSingleThreadExecutor();
        private final ConcurrentLinkedQueue<BodyChannel> bodies         = new ConcurrentLinkedQueue<>();
        private final CompletableFuture<Observation>     outcome        = new CompletableFuture<>();
        private final CountDownLatch                     firstChunk     = new CountDownLatch(1);
        private final AtomicReference<Thread>            reader         = new AtomicReference<>();
        private final AtomicReference<NetChannel>        requestChannel = new AtomicReference<>();
        private final List<Connection>                   connections    = new CopyOnWriteArrayList<>();
        private final CountDownLatch                     cancelled      = new CountDownLatch(1);
        private final AtomicInteger                      cancellations  = new AtomicInteger();
        private final boolean                            failCancellation;
        private final Connector                          connector;
        private final OkHttpClient                       client;
        private final Protocol                           protocol;
        private final boolean                            secure         = !StringUtils.equals(transport, "TCP");

        private Peer() throws Exception {
            this(false);
        }

        private Peer(boolean failCancellation) throws Exception {
            this(failCancellation, null);
        }

        private Peer(boolean failCancellation, NativeReadGate allocator) throws Exception {
            NetConfig netConfig = new NetConfig();
            if (allocator != null) {
                netConfig.setIoThreads(1);
                netConfig.setTaskThreads(2);
                netConfig.setBufAllocator(allocator);
            }
            this.manager = new NetManager(netConfig);
            this.failCancellation = failCancellation;
            this.protocol = http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
            ServerConfig.Builder config = ServerConfig.builder().http2(true).bodyQueueCapacity(2).maxChunkSize(16 * 1024).backpressureStrategy(BackpressureStrategy.limitedWait(100));

            OkHttpClient.Builder client = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(10, TimeUnit.SECONDS).callTimeout(15, TimeUnit.SECONDS).eventListener(new EventListener() {
                @Override
                public void connectionAcquired(Call call, Connection connection) {
                    connections.add(connection);
                }

                @Override
                public void requestBodyStart(Call call) {
                    // Arm after connection acquisition so late warmup traffic cannot stop the upload test early.
                    if (allocator != null) {
                        allocator.armed.set(true);
                    }
                }
            });
            if (this.secure) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(tls.server);
                ssl.setProtocols(new String[] { transport });
                config.ssl(ssl);
                this.connector = new HttpsConnector(null);
                client.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build()));
                client.protocols(http2 ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                this.connector = new HttpConnector(null);
                client.protocols(List.of(this.protocol));
            }
            this.client = client.build();
            try {
                this.connector.start(this.manager, new InetSocketAddress("127.0.0.1", 0), config.build(), this);
            } catch (Throwable e) {
                close();
                throw e;
            }
        }

        private void probeAvailable() throws Exception {
            // Reuse the upload caller's JDK socket-buffer cache for probes as well.
            this.calls.submit(() -> {
                try (Response response = this.client.newCall(new Request.Builder().url(this.url("/probe")).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(this.protocol, response.protocol());
                    assertEquals("0:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest()), response.body().string());
                }
                return null;
            }).get(5, TimeUnit.SECONDS);
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://localhost:" + this.connector.getLocalAddress().getPort() + path;
        }

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest request, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            String path = request.uri();
            this.requestChannel.set(channel);
            if (!(request instanceof FullHttpRequest)) {
                headers.release();
                request.release();
            }
            this.bodies.add(body);
            this.consumers.execute(() -> consume(path, body, response));
        }

        private void consume(String path, BodyChannel body, ResponseSink response) {
            int bytes = 0;
            try {
                MessageDigest digest = MessageDigest.getInstance("SHA-256");
                while (!body.isComplete()) {
                    if (StringUtils.equals(path, "/cancel") && bytes > 0) {
                        this.reader.set(Thread.currentThread());
                    }
                    HttpContent chunk = body.read(30, TimeUnit.SECONDS);
                    if (chunk == null) {
                        break;
                    }

                    try {
                        byte[] data = chunk.content().asByteArray();
                        bytes += data.length;
                        digest.update(data);
                        if (bytes > 0) {
                            this.firstChunk.countDown();
                        }
                    } finally {
                        chunk.release();
                    }
                }
                boolean complete = body.isComplete();
                if (!StringUtils.equals(path, "/probe")) {
                    this.outcome.complete(new Observation(bytes, complete));
                }
                if (complete) {
                    byte[] answer = (bytes + ":" + HexFormat.of().formatHex(digest.digest())).getBytes(StandardCharsets.US_ASCII);
                    DefaultHttpHeaders fields = new DefaultHttpHeaders();
                    fields.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(answer.length));
                    response.sendHeaders(200, fields, false);
                    fields.release();
                    response.sendContent(ByteBuf.wrap(answer), true);
                }
            } catch (HttpProtocolException e) {
                if (StringUtils.equals(path, "/cancel")) {
                    this.outcome.complete(new Observation(bytes, body.isComplete(), e));
                } else {
                    this.outcome.completeExceptionally(e);
                }
            } catch (Throwable e) {
                this.outcome.completeExceptionally(e);
            } finally {
                body.close();
                this.bodies.remove(body);
            }
        }

        @Override
        public void onHttpCancelled(NetChannel channel, ResponseSink response) {
            this.cancellations.incrementAndGet();
            this.cancelled.countDown();
            if (this.failCancellation) {
                throw new IllegalStateException("injected cancellation callback failure");
            }
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            this.outcome.completeExceptionally(new AssertionError("unexpected WebSocket request"));
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }

        @Override
        public void close() throws Exception {
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();
            this.connector.stop();
            this.manager.shutdown();
            for (BodyChannel body : this.bodies) {
                body.close();
            }
            this.calls.shutdownNow();
            this.consumers.shutdownNow();

            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(this.consumers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static final class NativeReadGate extends BasicByteBufAllocator {
        private static final StackWalker CALLER        = StackWalker.getInstance();
        private static final String      RECEIVE_OWNER = "net.hasor.neta.channel.transport.tcp.TcpRcvCompletionHandler";
        private static final String      SEND_OWNER    = "net.hasor.neta.channel.transport.tcp.TcpSndCompletionHandler";
        private static final String      TLS_OWNER     = "net.hasor.neta.codec.ssl.SslHandle";

        private final AtomicBoolean    armed      = new AtomicBoolean();
        private final CountDownLatch   copying    = new CountDownLatch(1);
        private final CountDownLatch   resume     = new CountDownLatch(1);
        private final List<RawBuffer>  rawBuffers = new CopyOnWriteArrayList<>();
        private final BufferPoolMXBean mappedPool = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream().filter(pool -> StringUtils.equals("mapped", pool.getName())).findFirst().orElseThrow();
        private final long             baseline   = this.mappedPool.getTotalCapacity();

        private NativeReadGate() {
            super(false, 4096, 4096);
        }

        @Override
        public ByteBuf buffer(int capacity) {
            boolean receiveCallback = this.armed.get() && CALLER.walk(frames -> frames.anyMatch(frame -> StringUtils.equals(RECEIVE_OWNER, frame.getClassName()) && StringUtils.equals("readCompleted", frame.getMethodName())));
            if (receiveCallback && this.armed.compareAndSet(true, false)) {
                this.copying.countDown();
                try {
                    assertTrue(this.resume.await(5, TimeUnit.SECONDS), "native receive copy was not released");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                }
            }
            return super.buffer(capacity);
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            String owner = CALLER.walk(frames -> frames.skip(1).findFirst().orElseThrow().getClassName());
            assertTrue(StringUtils.equals(RECEIVE_OWNER, owner) || StringUtils.equals(SEND_OWNER, owner) || StringUtils.equals(TLS_OWNER, owner), "unexpected raw allocation: " + owner);
            ByteBuffer buffer = TransportBufferProbe.mapTransportBuffer(capacity);
            assertTrue(buffer.isDirect());
            this.rawBuffers.add(new RawBuffer(owner, buffer));
            return buffer;
        }

        @Override
        public boolean isDirect() {
            // Application ByteBufs use heap storage. Only raw transport storage is mapped.
            return false;
        }

        private long assertReady(NetChannel channel, String transport) {
            assertInstanceOf(TcpChannel.class, channel);
            TcpSoConfig config = (TcpSoConfig) channel.getConfig();
            List<Integer> receive = this.capacities(RECEIVE_OWNER);
            List<Integer> send = this.capacities(SEND_OWNER);
            List<Integer> tls = this.capacities(TLS_OWNER);
            assertEquals(List.of(config.getSwapRcvBuf()), receive);
            assertEquals(List.of(config.getSwapSndBuf()), send);

            if (StringUtils.equals("TCP", transport)) {
                assertNull(channel.findProtoContext(SslContext.class));
                assertTrue(tls.isEmpty());
            } else {
                SslContext context = channel.findProtoContextByPath(SslContext.class, "tls-detect", "tls");
                assertNotNull(context);
                assertTrue(context.isReady());
                assertEquals(transport, context.getProtocol());
                // A handshake can replace staging buffers. Four positive allocations are required in either case.
                assertTrue(tls.size() >= 4);
                assertTrue(tls.stream().allMatch(capacity -> capacity > 0));
            }

            long ready = this.capacity();
            long swaps = config.getSwapRcvBuf() + (long) config.getSwapSndBuf();
            long minimum = swaps + tls.stream().sorted().limit(4).mapToLong(Integer::longValue).sum();
            long maximum = swaps + tls.stream().mapToLong(Integer::longValue).sum();
            assertTrue(ready >= minimum && ready <= maximum, "ready mapped storage " + ready + " outside the recorded allocation bounds " + minimum + ".." + maximum);
            return ready;
        }

        private List<Integer> capacities(String owner) {
            return this.rawBuffers.stream().filter(entry -> StringUtils.equals(owner, entry.owner)).map(entry -> entry.buffer.capacity()).toList();
        }

        private long capacity() {
            return this.mappedPool.getTotalCapacity() - this.baseline;
        }

        private void awaitCapacity(long expected, String phase) throws InterruptedException {
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                long observed = this.capacity();
                while (observed != expected && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                    observed = this.capacity();
                }
                System.out.println("TRANSPORT_STORAGE phase=" + phase + " mappedCapacity=" + observed + " expected=" + expected);
                assertEquals(expected, observed, phase + " mapped storage");
            } finally {
                // A capacity drop while the wrappers are strongly held requires explicit transport cleanup.
                Reference.reachabilityFence(this.rawBuffers);
            }
        }

        private List<ObservedWrapper> observeWrappers() {
            List<ObservedWrapper> wrappers = this.rawBuffers.stream().map(ObservedWrapper::new).toList();
            this.rawBuffers.clear();
            return wrappers;
        }

        private void awaitDetachedWrappers() throws InterruptedException {
            List<ObservedWrapper> wrappers = this.observeWrappers();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (wrappers.stream().anyMatch(wrapper -> !wrapper.refersTo(null)) && System.nanoTime() < deadline) {
                System.gc();
                Thread.sleep(25);
            }
            List<String> retained = wrappers.stream().filter(wrapper -> !wrapper.refersTo(null)).map(wrapper -> wrapper.owner).toList();
            assertTrue(retained.isEmpty(), "closed channel retained raw buffer wrappers allocated by " + retained);
        }

        private static final class ObservedWrapper extends WeakReference<ByteBuffer> {
            private final String owner;

            private ObservedWrapper(RawBuffer entry) {
                super(entry.buffer);
                this.owner = entry.owner;
            }
        }

        private static final class RawBuffer {
            private final String owner;
            private final ByteBuffer buffer;

            private RawBuffer(String owner, ByteBuffer buffer) {
                this.owner = owner;
                this.buffer = buffer;
            }

            public String getOwner() {
                return this.owner;
            }

            public ByteBuffer getBuffer() {
                return this.buffer;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof RawBuffer other
                    && java.util.Objects.equals(this.owner, other.owner)
                    && java.util.Objects.equals(this.buffer, other.buffer);
            }

            @Override
            public int hashCode() {
                int hash = java.util.Objects.hashCode(this.owner);
                hash = 31 * hash + java.util.Objects.hashCode(this.buffer);
                return hash;
            }

            @Override
            public String toString() {
                return "RawBuffer[owner=" + this.owner + ", buffer=" + this.buffer + "]";
            }
        }
    }

    private static final class Observation {
        private final int bytes;
        private final boolean complete;
        private final HttpProtocolException failure;

        private Observation(int bytes, boolean complete, HttpProtocolException failure) {
            this.bytes = bytes;
            this.complete = complete;
            this.failure = failure;
        }

        private Observation(int bytes, boolean complete) {
            this(bytes, complete, null);
        }

        public int getBytes() {
            return this.bytes;
        }

        public boolean isComplete() {
            return this.complete;
        }

        public HttpProtocolException getFailure() {
            return this.failure;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Observation other
                && this.bytes == other.bytes
                && this.complete == other.complete
                && java.util.Objects.equals(this.failure, other.failure);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.bytes);
            hash = 31 * hash + Boolean.hashCode(this.complete);
            hash = 31 * hash + java.util.Objects.hashCode(this.failure);
            return hash;
        }

        @Override
        public String toString() {
            return "Observation[bytes=" + this.bytes + ", complete=" + this.complete + ", failure=" + this.failure + "]";
        }
    }

    private static void awaitWaiting(AtomicReference<Thread> reader) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            Thread thread = reader.get();
            if (thread != null && thread.getState() == Thread.State.TIMED_WAITING) {
                return;
            }

            Thread.sleep(1);
        }
        fail("consumer did not wait for more request body data");
    }
}
