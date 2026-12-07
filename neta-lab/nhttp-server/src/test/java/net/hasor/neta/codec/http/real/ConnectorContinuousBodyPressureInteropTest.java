/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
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
import okhttp3.*;
import okio.BufferedSink;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, bytes={1}, chunked={2}", quoteTextArguments = false)
@MethodSource("parameters")
public class ConnectorContinuousBodyPressureInteropTest {
    private static final byte[]            BLOCK = new byte[16384];
    private static       ServletInteropTls tls;
    private final        String            transport;
    private final        int               bodyBytes;
    private final        boolean           chunked;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (int bytes : new int[] { 2 * 1024 * 1024, 8 * 1024 * 1024 }) {
                result.add(new Object[] { transport, bytes, false });
                result.add(new Object[] { transport, bytes, true });
            }
        }

        return result;
    }

    public ConnectorContinuousBodyPressureInteropTest(String transport, int bodyBytes, boolean chunked) {
        this.transport = transport;
        this.bodyBytes = bodyBytes;
        this.chunked = chunked;
    }

    @BeforeAll
    public static void initialize() throws Exception {
        tls = ServletInteropTls.create();
        for (int i = 0; i < BLOCK.length; i++) {
            BLOCK[i] = (byte) (i * 31 + 7);
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedSmallConsumptionKeepsTransportAndActiveBuffersBounded() throws Exception {
        verifyPressure(false);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownDuringContinuousPressureReleasesThePartialUpload() throws Exception {
        verifyPressure(true);
    }

    private void verifyPressure(boolean shutdown) throws Exception {
        LocalAllocator allocator = new LocalAllocator();
        NetConfig netConfig = new NetConfig();
        netConfig.setIoThreads(1);
        netConfig.setTaskThreads(2);
        netConfig.setBufAllocator(allocator);
        NetManager manager = new NetManager(netConfig);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        ExecutorService sender = Executors.newSingleThreadExecutor();
        CountDownLatch startReading = new CountDownLatch(1);
        CountDownLatch pressure = new CountDownLatch(1);
        CountDownLatch progressed = new CountDownLatch(1);
        CountDownLatch finishWriting = new CountDownLatch(1);
        AtomicInteger waits = new AtomicInteger();
        AtomicLong maximumAhead = new AtomicLong();
        AtomicLong maximumActiveBytes = new AtomicLong();
        List<Connection> connections = new CopyOnWriteArrayList<>();
        CompletableFuture<Long> consumed = new CompletableFuture<>();
        ServerConfig.Builder configuration = ServerConfig.builder().http2(false).maxContentLength(0).maxChunkSize(4096).bodyQueueCapacity(1).backpressureStrategy((channel, content) -> {
            waits.incrementAndGet();
            pressure.countDown();
            return BackpressureStrategy.Decision.waitFor(5000);
        });
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        Connector connector = secure ? new HttpsConnector(null) : new HttpConnector(null);

        OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).callTimeout(45, TimeUnit.SECONDS).eventListener(new EventListener() {
            @Override
            public void connectionAcquired(Call call, Connection connection) {
                connections.add(connection);
            }
        });
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.transport });
            configuration.ssl(ssl);
            clientBuilder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        }
        OkHttpClient client = clientBuilder.build();
        try {
            connector.start(manager, new InetSocketAddress("127.0.0.1", 0), configuration.build(), new RequestDispatchCallback() {
                @Override
                public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
                    worker.execute(() -> {
                        try {
                            assertTrue(startReading.await(5, TimeUnit.SECONDS));
                            MessageDigest digest = MessageDigest.getInstance("SHA-256");
                            long count = 0;
                            boolean last = false;

                            while (!last) {
                                HttpContent content = body.read(5, TimeUnit.SECONDS);
                                if (content == null) {
                                    throw new EOFException("input ended before its terminal chunk");
                                }

                                try {
                                    byte[] bytes = content.content().asByteArray();
                                    count += bytes.length;
                                    digest.update(bytes);
                                    last = content instanceof LastHttpContent;
                                } finally {
                                    content.release();
                                }
                                if (count >= 256 * 1024) {
                                    progressed.countDown();
                                }
                                if (line.method() == HttpMethod.POST) {
                                    synchronized (channel) {
                                        long ahead = channel.getMonitor().getRcvCounterBytes() - count;
                                        maximumAhead.accumulateAndGet(ahead, Math::max);
                                        // Includes conservative cumulative framing and TLS record overhead.
                                        assertTrue(ahead <= 256 * 1024 + bodyBytes / 512, "upstream backlog grew with consumed bytes: " + ahead);
                                        ByteBufAllocatorMetric metric = allocator.metric();
                                        long active = metric.heapActiveBytes() + metric.directActiveBytes();
                                        maximumActiveBytes.accumulateAndGet(active, Math::max);
                                        assertTrue(active <= 512 * 1024, "active allocator buffers grew with the upload: " + active);
                                    }
                                }
                                Thread.sleep(2);
                            }
                            String answer = count + ":" + HexFormat.of().formatHex(digest.digest());
                            DefaultHttpHeaders reply = new DefaultHttpHeaders();
                            byte[] encoded = answer.getBytes(StandardCharsets.US_ASCII);
                            reply.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(encoded.length));
                            try {
                                response.sendHeaders(200, reply, false);
                            } finally {
                                reply.release();
                            }
                            response.sendContent(ByteBuf.wrap(encoded), true);
                            consumed.complete(count);
                        } catch (Throwable failure) {
                            consumed.completeExceptionally(failure);
                            channel.closeNow();
                        } finally {
                            body.close();
                            headers.release();
                            line.release();
                        }
                    });
                }

                @Override
                public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
                    throw new AssertionError("unexpected WebSocket upgrade");
                }

                @Override
                public void onConnectionOpen(NetChannel channel) {
                }

                @Override
                public void onConnectionClose(NetChannel channel) {
                }
            });
            String url = (secure ? "https" : "http") + "://localhost:" + connector.getLocalAddress().getPort() + "/slow";
            java.util.concurrent.Future<String> received = sender.submit(() -> {
                RequestBody body = new RequestBody() {
                    @Override
                    public MediaType contentType() {
                        return MediaType.parse("application/octet-stream");
                    }

                    @Override
                    public long contentLength() {
                        return chunked ? -1 : bodyBytes;
                    }

                    @Override
                    public void writeTo(BufferedSink sink) throws IOException {
                        for (int offset = 0; offset < bodyBytes; offset += BLOCK.length) {
                            if (shutdown && offset == 512 * 1024) {
                                sink.flush();
                                try {
                                    if (!finishWriting.await(10, TimeUnit.SECONDS)) {
                                        throw new IOException("shutdown test did not release the producer");
                                    }
                                } catch (InterruptedException failure) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(failure);
                                }
                            }
                            sink.write(BLOCK);
                        }
                    }
                };
                try (Response response = client.newCall(new Request.Builder().url(url).post(body).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(Protocol.HTTP_1_1, response.protocol());
                    return response.body().string();
                }
            });

            assertTrue(pressure.await(5, TimeUnit.SECONDS), "producer never encountered the full one-slot queue");

            startReading.countDown();

            if (shutdown) {
                assertTrue(progressed.await(5, TimeUnit.SECONDS), "the consumer made no progress before shutdown");
                manager.shutdown();
                finishWriting.countDown();
                ExecutionException bodyFailure = assertThrows(ExecutionException.class, () -> consumed.get(5, TimeUnit.SECONDS));
                assertTrue(bodyFailure.getCause() instanceof IOException || bodyFailure.getCause() instanceof HttpProtocolException, bodyFailure.getCause().toString());
                ExecutionException peerFailure = assertThrows(ExecutionException.class, () -> received.get(5, TimeUnit.SECONDS));
                assertInstanceOf(IOException.class, peerFailure.getCause(), peerFailure.getCause().toString());
            } else {
                assertEquals(Long.valueOf(this.bodyBytes), consumed.get(30, TimeUnit.SECONDS));
                MessageDigest expected = MessageDigest.getInstance("SHA-256");
                for (int offset = 0; offset < this.bodyBytes; offset += BLOCK.length) {
                    expected.update(BLOCK);
                }
                assertEquals(this.bodyBytes + ":" + HexFormat.of().formatHex(expected.digest()), received.get(5, TimeUnit.SECONDS));
                try (Response probe = client.newCall(new Request.Builder().url(url + "/probe").build()).execute()) {
                    assertEquals(200, probe.code());
                    assertEquals("0:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest()), probe.body().string());
                }

                assertEquals(2, connections.size());
                assertSame(connections.get(0), connections.get(1), "a reconnect hid leftover request framing");
            }
            assertTrue(waits.get() > (shutdown ? 10 : 100), "only initial suspension was exercised");
            System.out.println("continuous pressure " + this.transport + " bytes=" + this.bodyBytes + " chunked=" + this.chunked + " shutdown=" + shutdown + " waits=" + waits.get() + " maximumAhead=" + maximumAhead.get() + " maximumActiveBytes=" + maximumActiveBytes.get());
        } finally {
            startReading.countDown();
            finishWriting.countDown();
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            connector.stop();
            manager.shutdown();
            worker.shutdownNow();
            sender.shutdownNow();

            assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(sender.awaitTermination(5, TimeUnit.SECONDS));
        }

        assertEquals(0, allocator.metric().heapActiveAllocations());
        assertEquals(0, allocator.metric().directActiveAllocations());
        assertEquals(0, allocator.metric().heapActiveBytes());
        assertEquals(0, allocator.metric().directActiveBytes());
    }

    private static final class LocalAllocator extends BasicByteBufAllocator {
        private LocalAllocator() {
            super(false, 4096, 4096);
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBuffer.allocateDirect(capacity);
        }

        @Override
        public boolean isDirect() {
            return true;
        }
    }
}
