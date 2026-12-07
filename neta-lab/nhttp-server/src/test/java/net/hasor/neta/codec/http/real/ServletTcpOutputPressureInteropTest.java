/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.*;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Isolated("Observes the JVM mapped-buffer pool")
@ParameterizedClass(autoCloseArguments = false, name = "transport={0},version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletTcpOutputPressureInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  String            version;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                result.add(new Object[] { transport, version });
            }
        }

        return result;
    }

    public ServletTcpOutputPressureInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodylessResponsesDoNotBypassNativeOutputAdmission() throws Exception {
        verifyBodylessOutputAdmission(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headResponsesDoNotBypassNativeOutputAdmission() throws Exception {
        verifyBodylessOutputAdmission(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodylessHeadersResumeExactlyAfterNativeReaderRecovery() throws Exception {
        verifyBodylessOutputAdmission(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headHeadersResumeExactlyAfterNativeReaderRecovery() throws Exception {
        verifyBodylessOutputAdmission(true, true);
    }

    private void verifyBodylessOutputAdmission(boolean head) throws Exception {
        verifyBodylessOutputAdmission(head, false);
    }

    private void verifyBodylessOutputAdmission(boolean head, boolean recover) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        AtomicInteger handled = new AtomicInteger();
        java.util.concurrent.atomic.AtomicLong peak = new java.util.concurrent.atomic.AtomicLong();
        java.util.concurrent.atomic.AtomicBoolean saturated = new java.util.concurrent.atomic.AtomicBoolean();
        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        HttpServlet servlet = new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                response.setStatus(head ? 200 : 204);
                response.setHeader("Connection", "keep-alive");
                if (StringUtils.equals(request.getRequestPath(), "/warmup")) {
                    return;
                }

                response.setHeader("X-Padding", "x".repeat(6000));
                NetChannel channel = accepted.getNow(null);
                try {
                    response.flushBuffer();
                } finally {
                    peak.accumulateAndGet(channel.getPendingSendBytes(), Math::max);
                    if (!channel.isWritable()) {
                        saturated.set(true);
                    }
                    handled.incrementAndGet();
                }
            }
        };

        try (Peer peer = new Peer(ResponseOutputLimits.builder().encodedHighWatermark(16384).writeTimeoutMillis(recover ? 10000 : 250).build(), servlet)) {
            NetChannel channel = peer.channel.get(3, TimeUnit.SECONDS);
            accepted.complete(channel);
            String method = head ? "HEAD" : "GET";
            String request = method + " /warmup " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
            peer.wire.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            peer.wire.getOutputStream().flush();
            ExactResponse warmup = new ExactResponse(0);
            HttpParser parser = new HttpParser(warmup);
            parser.setHeadResponse(head);
            byte[] input = new byte[8192];
            while (!parser.isComplete()) {
                int size = peer.wire.getInputStream().read(input);
                assertTrue(size > 0, "warmup response ended early");
                ByteBuffer bytes = ByteBuffer.wrap(input, 0, size);
                parser.parseNext(bytes);
                assertFalse(bytes.hasRemaining());
            }

            assertEquals(head ? 200 : 204, warmup.status);
            assertEquals(version, warmup.version);
            assertEquals(1, warmup.completed);
            assertEquals(0, warmup.bytes);
            if (head) {
                assertEquals("0", warmup.contentLength);
            } else {
                assertNull(warmup.contentLength);
            }
            assertNull(warmup.transferEncoding);

            String burst = (method + " /empty " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n").repeat(64);
            peer.wire.getOutputStream().write(burst.getBytes(StandardCharsets.US_ASCII));
            peer.wire.getOutputStream().flush();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            if (recover) {
                while (!saturated.get() && !channel.isClose() && System.nanoTime() < deadline)
                    Thread.sleep(5);
                assertFalse(channel.isClose());
                assertTrue(handled.get() < 64, "all headers escaped before reader recovery");

                ByteBuffer remaining = ByteBuffer.allocate(0);
                for (int i = 0; i < 64; i++) {
                    ExactResponse response = new ExactResponse(0);
                    HttpParser next = new HttpParser(response);
                    next.setHeadResponse(head);
                    while (!next.isComplete()) {
                        if (!remaining.hasRemaining()) {
                            int size = peer.wire.getInputStream().read(input);
                            assertTrue(size > 0, "admitted header was truncated");
                            remaining = ByteBuffer.wrap(input, 0, size);
                        }
                        next.parseNext(remaining);
                    }

                    assertEquals(head ? 200 : 204, response.status);
                    assertEquals(version, response.version);
                    assertEquals("x".repeat(6000), response.padding);
                    assertEquals(1, response.completed);
                    assertEquals(0, response.bytes);
                    // HEAD may describe the coding an ordinary GET would have used (RFC 9112 6.1).
                    assertEquals(head && StringUtils.equals(version, "HTTP/1.1") ? "chunked" : null, response.transferEncoding);
                    assertNull(response.contentLength);
                }

                assertFalse(remaining.hasRemaining(), "unexpected bytes after the final response");
                assertFalse(channel.isClose());
            } else {
                while (handled.get() < 64 && !channel.isClose() && System.nanoTime() < deadline)
                    Thread.sleep(5);
                assertTrue(handled.get() == 64 || channel.isClose(), "response workers made no bounded progress");
            }

            assertTrue(saturated.get(), "slow-reader saturation premise is missing");
            assertTrue(peak.get() < 65536, "bodyless responses bypassed the 16 KiB high watermark: peak=" + peak.get());
            System.out.println("HEADER_ADMISSION " + transport + " " + version + " head=" + head + " recover=" + recover + " peak=" + peak.get());

            peer.resetTransport();
            assertTrue(peer.closed.await(5, TimeUnit.SECONDS));
            awaitAllocationBaseline(metric, originalBytes, originalAllocations);
            peer.assertSuccessor();
        }
        awaitAllocationBaseline(metric, originalBytes, originalAllocations);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetBlocksProducerUntilNativeReaderResumes() throws Exception {
        verifyOutputAdmission(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetWakesProducerAfterNativeReset() throws Exception {
        verifyOutputAdmission(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void singleLargeStreamingWriteUsesBoundedAdmission() throws Exception {
        verifyOutputAdmission(false, true);
    }

    private void verifyOutputAdmission(boolean reset) throws Exception {
        verifyOutputAdmission(reset, false);
    }

    private void verifyOutputAdmission(boolean reset, boolean singleWrite) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();

        TransportBufferProbe staging = new TransportBufferProbe();
        try (Peer peer = new Peer(ResponseOutputLimits.builder().encodedHighWatermark(65536).writeTimeoutMillis(10000).build(), null, staging)) {
            AsyncContext writer = peer.writer.get(5, TimeUnit.SECONDS);
            NetChannel channel = peer.channel.get(5, TimeUnit.SECONDS);
            staging.assertReady(channel, this.transport);

            java.util.concurrent.Future<Throwable> result = executor.submit(() -> {
                try {
                    if (singleWrite) {
                        byte[] body = new byte[2 * 1024 * 1024 + 2];
                        for (int i = 1; i < body.length - 1; i++)
                            body[i] = (byte) expectedByte(i - 1);
                        writer.getResponse().getOutputStream().write(body, 1, body.length - 2);
                        writer.getResponse().flushBuffer();
                    } else {
                        byte[] chunk = new byte[16384];
                        for (int i = 0; i < 128; i++) {
                            for (int j = 0; j < chunk.length; j++)
                                chunk[j] = (byte) expectedByte((long) i * chunk.length + j);
                            writer.getResponse().write(chunk);
                            writer.getResponse().flushBuffer();
                        }
                    }
                    writer.complete();
                    channel.close();
                    return null;
                } catch (Throwable failure) {
                    channel.closeNow();
                    return failure;
                }
            });

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

            while (channel.isWritable() && !result.isDone() && System.nanoTime() < deadline)
                Thread.sleep(5);

            assertFalse(channel.isWritable());
            assertThrows(java.util.concurrent.TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            awaitBlockedOutput(channel, 2 * 1024 * 1024);

            assertFalse(channel.isWritable());
            assertTrue(channel.getPendingSendBytes() > 32768);
            // Body admission stops at the high watermark; one chunk plus framing/TLS may cross it.
            assertTrue(channel.getPendingSendBytes() < 128 * 1024);
            staging.assertStable("bounded-output-saturated");
            if (reset) {
                peer.resetTransport();
                assertInstanceOf(IOException.class, result.get(5, TimeUnit.SECONDS));
            } else {
                peer.readExactResponseToEof(2 * 1024 * 1024);
                assertNull(result.get(5, TimeUnit.SECONDS));
            }

            assertTrue(peer.closed.await(5, TimeUnit.SECONDS));
            assertTrue(peer.completed.await(5, TimeUnit.SECONDS));
            staging.assertDetached();

            awaitAllocationBaseline(metric, originalBytes, originalAllocations);
            peer.assertSuccessor();
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
        awaitAllocationBaseline(metric, originalBytes, originalAllocations);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedStreamingOutputReleasesOnPeerResetAndAcceptsSuccessor() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();

        TransportBufferProbe staging = new TransportBufferProbe();
        try (Peer peer = new Peer(staging)) {
            AsyncContext writer = peer.writer.get(5, TimeUnit.SECONDS);
            OutputStream output = writer.getResponse().getOutputStream();
            NetChannel channel = peer.channel.get(5, TimeUnit.SECONDS);
            staging.assertReady(channel, this.transport);

            long readyBytes = metric.totalActiveBytes();
            long readyAllocations = metric.totalActiveAllocations();
            byte[] chunk = new byte[16384];
            Arrays.fill(chunk, (byte) 37);
            for (int batch = 1; batch <= 2; batch++) {
                for (int i = 0; i < 256; i++) {
                    writer.getResponse().write(chunk);
                    writer.getResponse().flushBuffer();
                }
                long submitted = (long) batch * 256 * chunk.length;
                long sent = awaitBlockedOutput(channel, submitted);
                assertFalse(channel.isClose());
                assertFalse(writer.isCompleted());
                assertTrue(channel.getPendingSendBytes() >= 65536);
                staging.assertStable("high-budget-batch-" + batch);
                System.out.println("TCP_STREAMING_OUTPUT_PRESSURE transport=" + transport + " version=" + version + " submitted=" + submitted + " sentIncludingFramingAndTls=" + sent + " activeBytesDelta=" + (metric.totalActiveBytes() - readyBytes) + " activeAllocationsDelta=" + (metric.totalActiveAllocations() - readyAllocations));
            }
            channel.setSendBufferWatermarks(0, 65536);
            assertFalse(channel.isWritable());
            var writable = channel.whenWritable();
            assertFalse(writable.isDone());
            peer.resetTransport();

            assertTrue(peer.closed.await(5, TimeUnit.SECONDS), "server did not observe native peer reset");
            assertTrue(peer.completed.await(5, TimeUnit.SECONDS), "blocked async response did not complete");
            assertTrue(writer.isCompleted());
            assertEquals(1, peer.errors.get());
            assertEquals(1, peer.completions.get());
            assertTrue(channel.isClose());
            assertTrue(writable.isDone());
            assertInstanceOf(SoCloseException.class, writable.getCause());
            assertFalse(channel.isWritable());

            staging.assertDetached();
            assertLateWritesRejected(writer.getResponse(), output);
            awaitAllocationBaseline(metric, originalBytes, originalAllocations);

            assertEquals(0, channel.getPendingSendBytes());
            peer.assertSuccessor();
        }
        awaitAllocationBaseline(metric, originalBytes, originalAllocations);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resumedReaderReceivesExactOutputBeforeGracefulClose() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();

        try (Peer peer = new Peer()) {
            AsyncContext writer = peer.writer.get(5, TimeUnit.SECONDS);
            OutputStream output = writer.getResponse().getOutputStream();
            NetChannel channel = peer.channel.get(5, TimeUnit.SECONDS);
            byte[] chunk = new byte[16384];
            long submitted = 0;

            for (int i = 0; i < 128; i++) {
                for (int j = 0; j < chunk.length; j++)
                    chunk[j] = (byte) expectedByte(submitted + j);
                writer.getResponse().write(chunk);
                writer.getResponse().flushBuffer();
                submitted += chunk.length;
            }

            awaitBlockedOutput(channel, submitted);
            writer.complete();
            var closed = channel.close();

            peer.readExactResponseToEof(submitted);
            closed.get(5, TimeUnit.SECONDS);

            assertTrue(peer.closed.await(5, TimeUnit.SECONDS));
            assertTrue(peer.completed.await(5, TimeUnit.SECONDS));
            assertTrue(writer.isCompleted());
            assertEquals(0, peer.errors.get());
            assertEquals(1, peer.completions.get());
            assertLateWritesRejected(writer.getResponse(), output);

            awaitAllocationBaseline(metric, originalBytes, originalAllocations);
            peer.assertSuccessor();
        }
        awaitAllocationBaseline(metric, originalBytes, originalAllocations);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resumedReaderRestoresWritabilityBeforeResponseCompletion() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();

        TransportBufferProbe staging = new TransportBufferProbe();
        try (Peer peer = new Peer(staging)) {
            AsyncContext writer = peer.writer.get(5, TimeUnit.SECONDS);
            NetChannel channel = peer.channel.get(5, TimeUnit.SECONDS);
            staging.assertReady(channel, this.transport);
            byte[] chunk = new byte[16384];
            long submitted = 0;

            for (int i = 0; i < 128; i++) {
                for (int j = 0; j < chunk.length; j++)
                    chunk[j] = (byte) expectedByte(submitted + j);
                writer.getResponse().write(chunk);
                writer.getResponse().flushBuffer();
                submitted += chunk.length;
            }

            awaitBlockedOutput(channel, submitted);
            assertTrue(channel.getPendingSendBytes() >= 65536);
            channel.setSendBufferWatermarks(0, 65536);
            assertFalse(channel.isWritable());
            var writable = channel.whenWritable();
            assertFalse(writable.isDone());
            staging.assertStable("before-reader-recovery");

            AtomicInteger readyBeforeCompletion = new AtomicInteger();
            peer.readExactResponseToEof(submitted, () -> {
                try {
                    assertSame(channel, writable.get(5, TimeUnit.SECONDS));
                } catch (Exception failure) {
                    throw new AssertionError(failure);
                }
                assertFalse(writer.isCompleted());
                assertFalse(channel.isClose());
                assertTrue(channel.isWritable());
                assertEquals(0, channel.getPendingSendBytes());
                staging.assertStable("after-reader-recovery");
                readyBeforeCompletion.incrementAndGet();
                writer.complete();
                channel.close();
            });

            assertEquals(1, readyBeforeCompletion.get());
            assertTrue(peer.completed.await(5, TimeUnit.SECONDS));
            assertTrue(peer.closed.await(5, TimeUnit.SECONDS));
            assertEquals(0, peer.errors.get());
            assertEquals(1, peer.completions.get());
            assertInstanceOf(SoCloseException.class, channel.whenWritable().getCause());

            staging.assertDetached();
            awaitAllocationBaseline(metric, originalBytes, originalAllocations);
            peer.assertSuccessor();
        }
        awaitAllocationBaseline(metric, originalBytes, originalAllocations);
    }

    private static int expectedByte(long offset) {
        return (int) (offset ^ (offset >>> 8) ^ (offset >>> 16) ^ (offset >>> 24)) & 0xff;
    }

    private static void assertLateWritesRejected(ServletResponse response, OutputStream output) {
        assertThrows(IOException.class, () -> response.write("late"));
        assertThrows(IOException.class, () -> response.write(new byte[] { 1 }));
        assertThrows(IOException.class, () -> response.write(new byte[] { 1, 2 }, 1, 1));
        assertThrows(IOException.class, () -> output.write(1));
        assertThrows(IOException.class, () -> output.write(new byte[] { 1 }));
        assertThrows(IOException.class, () -> output.write(new byte[] { 1, 2 }, 1, 1));
        assertThrows(IOException.class, output::flush);
        assertThrows(IOException.class, response::flushBuffer);
    }

    private static void awaitAllocationBaseline(ByteBufAllocatorMetric metric, long originalBytes, long originalAllocations) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && (metric.totalActiveBytes() != originalBytes || metric.totalActiveAllocations() != originalAllocations))
            Thread.sleep(1);

        assertEquals(originalBytes, metric.totalActiveBytes(), "closed TCP output retains buffer bytes");
        assertEquals(originalAllocations, metric.totalActiveAllocations(), "closed TCP output retains buffers");
    }

    private static long awaitBlockedOutput(NetChannel channel, long submitted) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        long unchangedSince = System.nanoTime();
        long previous = -1;

        while (System.nanoTime() < deadline) {
            channel.getLastSndTime();
            long sent = channel.getSndBytes();
            assertTrue(sent < submitted, "native socket did not retain output; pressure premise is missing");
            assertFalse(channel.isClose());
            if (sent != previous) {
                previous = sent;
                unchangedSince = System.nanoTime();
            } else if (sent > 0 && System.nanoTime() - unchangedSince >= TimeUnit.MILLISECONDS.toNanos(200)) {
                return sent;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("native output did not reach a stable blocked observation");
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer                  server;
        private final CompletableFuture<AsyncContext> writer      = new CompletableFuture<>();
        private final CompletableFuture<NetChannel>   channel     = new CompletableFuture<>();
        private final CountDownLatch                  closed      = new CountDownLatch(1);
        private final CountDownLatch                  completed   = new CountDownLatch(1);
        private final AtomicInteger                   errors      = new AtomicInteger();
        private final AtomicInteger                   completions = new AtomicInteger();
        private final Socket                          raw         = new Socket();
        private final boolean                         secure      = !StringUtils.equals(transport, "TCP");
        private final OkHttpClient                    client;
        private       Socket                          wire;
        private final NetListen                       listener;

        private Peer() throws Exception {
            this(null);
        }

        private Peer(TransportBufferProbe staging) throws Exception {
            this(ResponseOutputLimits.builder().encodedHighWatermark(16 * 1024 * 1024).build(), null, staging);
        }

        private Peer(net.hasor.nhttp.server.ResponseOutputLimits limits, HttpServlet servlet) throws Exception {
            this(limits, servlet, null);
        }

        private Peer(ResponseOutputLimits limits, HttpServlet servlet, TransportBufferProbe staging) throws Exception {
            NetConfig networkConfig = new NetConfig();
            if (staging != null) {
                networkConfig.setBufAllocator(staging);
            }
            TcpSoConfig socketConfig = new TcpSoConfig();
            socketConfig.setSoSndBuf(4096);
            this.server = new NetaHttpServer(networkConfig).http2(false).responseOutputLimits(limits).tcpConfig(socketConfig);

            OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).connectTimeout(3, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(7, TimeUnit.SECONDS);
            if (this.secure) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(tls.server);
                ssl.setProtocols(new String[] { transport });
                this.server.ssl(ssl);
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build()));
            }
            this.client = builder.build();

            this.server.addListener(new ServerListener() {
                @Override
                public void onConnectionOpened(long id, SocketAddress remote) {
                    channel.complete((NetChannel) server.getNetManager().findChannel(id));
                }

                @Override
                public void onConnectionClosed(long id, SocketAddress remote) {
                    NetChannel first = channel.getNow(null);
                    if (first != null && first.getChannelId() == id) {
                        closed.countDown();
                    }
                }
            }).addServlet("/*", servlet != null ? servlet : new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                        response.write("available");
                        return;
                    }

                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onError(AsyncContext context, Throwable cause) {
                            errors.incrementAndGet();
                        }

                        @Override
                        public void onComplete(AsyncContext context) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    response.startStreaming();
                    writer.complete(owner);
                }
            });
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
                this.raw.setReceiveBufferSize(65536);
                this.raw.connect(new InetSocketAddress("localhost", this.listener.getListenPort()), 3000);
                this.raw.setSoTimeout(5000);
                this.wire = this.raw;
                if (this.secure) {
                    SSLSocket ssl = (SSLSocket) tls.client.getSocketFactory().createSocket(this.raw, "localhost", this.listener.getListenPort(), true);
                    this.wire = ssl;
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "http/1.1" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();

                    assertEquals(transport, ssl.getSession().getProtocol());
                    assertEquals("http/1.1", ssl.getApplicationProtocol());
                }
                if (servlet == null) {
                    String request = "GET /stream " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
                    this.wire.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
                    this.wire.getOutputStream().flush();
                }
            } catch (Throwable failure) {
                close();
                throw failure;
            }
        }

        private void resetTransport() throws IOException {
            this.raw.setSoLinger(true, 0);
            this.raw.close();
        }

        private void readExactResponseToEof(long expectedLength) throws IOException {
            readExactResponseToEof(expectedLength, null);
        }

        private void readExactResponseToEof(long expectedLength, Runnable bodyRead) throws IOException {
            this.raw.setReceiveBufferSize(1024 * 1024);
            ExactResponse response = new ExactResponse(expectedLength);
            HttpParser parser = new HttpParser(response);
            byte[] input = new byte[8192];
            int count;
            while ((count = this.wire.getInputStream().read(input)) != -1) {
                assertEquals(0, response.completed, "application bytes follow a complete response");
                ByteBuffer bytes = ByteBuffer.wrap(input, 0, count);
                while (bytes.hasRemaining()) {
                    int before = bytes.position();
                    parser.parseNext(bytes);

                    assertTrue(bytes.position() > before, "Jetty parser made no progress");
                    assertFalse(parser.isComplete() && bytes.hasRemaining(), "trailing bytes after response");
                }
                if (response.bytes == expectedLength && bodyRead != null) {
                    bodyRead.run();
                    bodyRead = null;
                }
            }

            parser.atEOF();
            parser.parseNext(ByteBuffer.allocate(0));

            assertEquals(200, response.status);
            assertEquals(version, response.version);
            assertEquals(1, response.started);
            assertEquals(1, response.completed);
            assertEquals(expectedLength, response.bytes);
            assertNull(response.contentLength);
            if (StringUtils.equals(version, "HTTP/1.0")) {
                assertNull(response.transferEncoding);
            } else {
                assertEquals("chunked", response.transferEncoding);
            }
        }

        private void assertSuccessor() throws IOException {
            String url = (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + "/probe";
            try (Response response = this.client.newCall(new Request.Builder().url(url).build()).execute()) {
                assertEquals(200, response.code());
                assertEquals(Protocol.HTTP_1_1, response.protocol());
                if (this.secure) {
                    assertEquals(transport, response.handshake().tlsVersion().javaName());
                }
                assertEquals("available", response.body().string());
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.raw.close();
                if (this.wire != null) {
                    this.wire.close();
                }
            } finally {
                this.client.dispatcher().cancelAll();
                this.client.connectionPool().evictAll();
                this.client.dispatcher().executorService().shutdownNow();
                this.server.stop();
            }
        }
    }

    private static final class ExactResponse implements HttpParser.ResponseHandler {
        private final long   expectedLength;
        private       long   bytes;
        private       int    started;
        private       int    completed;
        private       int    status;
        private       String version;
        private       String transferEncoding;
        private       String contentLength;
        private       String padding;

        private ExactResponse(long expectedLength) {
            this.expectedLength = expectedLength;
        }

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.started++;
            this.version = version.asString();
            this.status = status;
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            while (content.hasRemaining()) {
                if (this.bytes >= this.expectedLength) {
                    fail("response exceeds submitted body");
                }
                int actual = content.get() & 0xff;
                if (actual != expectedByte(this.bytes)) {
                    fail("incorrect response byte at " + this.bytes + ": " + actual);
                }
                this.bytes++;
            }
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "transfer-encoding")) {
                assertNull(this.transferEncoding, "duplicate Transfer-Encoding");
                this.transferEncoding = field.getValue();
            } else if (StringUtils.equalsIgnoreCase(field.getName(), "content-length")) {
                assertNull(this.contentLength, "duplicate Content-Length");
                this.contentLength = field.getValue();
            } else if (StringUtils.equalsIgnoreCase(field.getName(), "x-padding")) {
                assertNull(this.padding, "duplicate X-Padding");
                this.padding = field.getValue();
            }
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.completed++;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty reported truncated queued output");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
