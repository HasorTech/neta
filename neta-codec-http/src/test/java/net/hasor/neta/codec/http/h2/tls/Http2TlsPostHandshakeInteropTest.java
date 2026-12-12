/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.GoAwayFrame;
import org.eclipse.jetty.http2.frames.PingFrame;
import org.eclipse.jetty.http2.frames.SettingsFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.io.Connection;
import org.eclipse.jetty.io.ssl.SslConnection;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},oneSlot={1},raw={2},separate={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2TlsPostHandshakeInteropTest {
    private static final int PREFACE  = -1;
    private static final int SETTINGS = 4;
    private static final int PING     = 6;

    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean raw : new boolean[] { false, true }) {
                    for (boolean separate : new boolean[] { false, true }) {
                        values.add(new Object[] { server, oneSlot, raw, separate });
                    }
                }
            }
        }

        return values;
    }

    private final boolean netaServer;
    private final boolean oneSlot;
    private final boolean raw;
    private final boolean separate;

    public Http2TlsPostHandshakeInteropTest(boolean netaServer, boolean oneSlot, boolean raw, boolean separate) {
        this.netaServer = netaServer;
        this.oneSlot = oneSlot;
        this.raw = raw;
        this.separate = separate;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fixtureWaitsForPeerSettingsBeforeTheFirstPing() throws Exception {
        try (Exchange exchange = new Exchange("TLSv1.2", true)) {
            exchange.ping(1);
            assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            assertTrue(exchange.peerErrors.isEmpty(), exchange.peerErrors.toString());
        }
    }

    @Test
    @Timeout(value = 25000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pingFailureCapturesLiveTlsCallbackBeforeCleanup() throws Exception {
        for (String version : new String[] { "TLSv1.2", "TLSv1.3" }) {
            try (Exchange exchange = new Exchange(version)) {
                exchange.ping(1);
                exchange.holdTlsInput = true;
                try {
                    exchange.sendPing(2).get(5, TimeUnit.SECONDS);
                    assertTrue(exchange.tlsInputEntered.await(5, TimeUnit.SECONDS), "TLS input did not reach the controlled gate");
                    AssertionError failure = assertThrows(AssertionError.class, () -> exchange.awaitPong(2, 100, TimeUnit.MILLISECONDS));
                    String report = failure.getMessage();
                    assertTrue(report.contains("phase=reply"), report);
                    assertTrue(report.contains("token=2"), report);
                    assertTrue(report.contains("channelClosed=false"), report);
                    assertTrue(report.contains("tlsCallbackActive=true"), report);
                    assertTrue(report.contains("tlsReady=true"), report);
                    assertTrue(report.contains("awaitTlsInput"), report);
                    String channelMonitor = exchange.channel.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(exchange.channel));
                    assertTrue(report.contains(channelMonitor), report);
                    assertFalse(exchange.channel.isClose(), "diagnostics must precede fixture teardown");
                } finally {
                    exchange.holdTlsInput = false;
                    exchange.releaseTlsInput.countDown();
                }
                exchange.awaitPong(2, 5, TimeUnit.SECONDS);
                exchange.ping(3);

                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
                assertTrue(exchange.peerErrors.isEmpty(), exchange.peerErrors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 25000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerKeyUpdateDoesNotStallAnEstablishedHttp2Connection() throws Exception {
        try (Exchange exchange = new Exchange("TLSv1.3")) {
            exchange.ping(1);
            for (long token = 2; token <= 4; token++) {
                exchange.keyUpdateThenPing(token);
            }
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentTls13StartupPreservesFirstAndSubsequentPings() throws Exception {
        verifyConcurrentConnections(false);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedTls13ConnectionDoesNotInterruptSiblingKeyUpdates() throws Exception {
        verifyConcurrentConnections(true);
    }

    private void verifyConcurrentConnections(boolean closeFirst) throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(2);
        config.setTaskThreads(2);
        NetManager manager = new NetManager(config);
        ExecutorService workers = Executors.newFixedThreadPool(4);
        CyclicBarrier startup = new CyclicBarrier(4);
        CyclicBarrier ready = new CyclicBarrier(4);
        CyclicBarrier firstPings = new CyclicBarrier(4);
        CountDownLatch firstClosed = new CountDownLatch(1);
        Queue<Long> channelIds = new ConcurrentLinkedQueue<>();
        List<Future<Void>> tasks = new ArrayList<>();

        try {
            for (int index = 0; index < 4; index++) {
                final int connection = index;
                tasks.add(workers.submit(() -> {
                    startup.await(5, TimeUnit.SECONDS);
                    try (Exchange exchange = new Exchange("TLSv1.3", false, manager)) {
                        assertSame(manager, exchange.channel.getContext().getNetManager());
                        channelIds.add(exchange.channel.getChannelId());
                        ready.await(5, TimeUnit.SECONDS);
                        exchange.ping(1000L * connection + 1);
                        firstPings.await(5, TimeUnit.SECONDS);
                        if (closeFirst && connection == 0) {
                            exchange.channel.closeNow();
                            assertTrue(exchange.channel.isClose());
                            firstClosed.countDown();
                            return null;
                        }

                        if (closeFirst) {
                            assertTrue(firstClosed.await(5, TimeUnit.SECONDS), "sibling connection did not close");
                        }
                        for (long token = 2; token <= 4; token++)
                            exchange.keyUpdateThenPing(1000L * connection + token);
                        exchange.assertHealthy();
                    }
                    return null;
                }));
            }
            for (Future<Void> task : tasks)
                task.get(30, TimeUnit.SECONDS);

            assertEquals(4, channelIds.size());
            assertEquals(4, channelIds.stream().distinct().count(), "connections must not share a channel identity");
        } finally {
            firstClosed.countDown();
            for (Future<?> task : tasks)
                task.cancel(true);
            workers.shutdownNow();
            try {
                assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS), "peer workers did not terminate");
            } finally {
                manager.shutdown();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerRenegotiationAfterPrefaceIsAProtocolError() throws Exception {
        try (Exchange exchange = new Exchange("TLSv1.2")) {
            exchange.ping(1);
            SSLEngine engine = exchange.tlsEndpoint().getSslConnection().getSSLEngine();
            assertEquals("TLSv1.2", engine.getSession().getProtocol());
            assertEquals("h2", engine.getApplicationProtocol());
            synchronized (exchange.tlsEndpoint()) {
                engine.beginHandshake();
                assertEquals(SSLEngineResult.HandshakeStatus.NEED_WRAP, engine.getHandshakeStatus());
            }
            CompletableFuture<Void> sent = new CompletableFuture<>();
            exchange.tlsEndpoint().write(Callback.from(() -> sent.complete(null), sent::completeExceptionally), ByteBuffer.allocate(0));
            exchange.peerClosed.get(5, TimeUnit.SECONDS);

            assertEquals(1L, exchange.localGoaway.get(5, TimeUnit.SECONDS).longValue(), "missing local PROTOCOL_ERROR for TLS renegotiation");
            assertEquals(1, exchange.initialHandshakes.get());
            assertEquals(1, exchange.restarts.get());
            assertTrue(exchange.channel.isClose(), "rejection must close Neta before fixture teardown");
            // Receiving and rejecting the restart can close the socket before Jetty finishes this write.
            try {
                sent.get(5, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                assertInstanceOf(IOException.class, failure.getCause(), "unexpected renegotiation write failure: " + failure);
                System.out.println("Verified TLS 1.2 PROTOCOL_ERROR, one restart and native closure before write failure: " + failure.getCause() + "; netaServer=" + netaServer + "; oneSlot=" + oneSlot + "; raw=" + raw + "; separate=" + separate);
            }
            // A TLS state that cannot encrypt application data need not deliver GOAWAY on the wire.
            for (Integer code : exchange.goaways) {
                assertEquals(Integer.valueOf(1), code);
            }
            assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            for (Throwable failure : exchange.peerErrors) {
                assertInstanceOf(ClosedChannelException.class, failure, "unexpected Jetty failure: " + failure);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unrelatedTlsSessionCannotCloseThisConnection() throws Exception {
        try (Exchange first = new Exchange("TLSv1.2"); Exchange second = new Exchange("TLSv1.2")) {
            first.ping(1);
            second.ping(1);
            SslContext other = second.channel.findProtoContext(SslContext.class);
            first.channel.fireEvent(SslHandshakeEvent.class, new SslHandshakeEvent(other, SslHandshakePhaseEnum.START, false));
            assertFalse(first.localGoaway.isDone(), "another TLS session changed HTTP/2 admission");
            first.ping(2);
            second.ping(2);

            assertTrue(first.errors.isEmpty(), first.errors.toString());
            assertTrue(second.errors.isEmpty(), second.errors.toString());
            assertTrue(first.peerErrors.isEmpty(), first.peerErrors.toString());
            assertTrue(second.peerErrors.isEmpty(), second.peerErrors.toString());
        }
    }

    private final class Exchange implements AutoCloseable {
        private final    NetManager                   manager;
        private final    boolean                      ownsManager;
        private final    InteropTls                   tls                = new InteropTls();
        private final    Queue<Throwable>             errors             = new ConcurrentLinkedQueue<>();
        private final    Queue<Throwable>             peerErrors         = new ConcurrentLinkedQueue<>();
        private final    LinkedBlockingQueue<Long>    pongs              = new LinkedBlockingQueue<>();
        private final    LinkedBlockingQueue<Integer> goaways            = new LinkedBlockingQueue<>();
        private final    CompletableFuture<Session>   accepted           = new CompletableFuture<>();
        private final    CompletableFuture<Void>      peerClosed         = new CompletableFuture<>();
        private final    CompletableFuture<Long>      localGoaway        = new CompletableFuture<>();
        private final    AtomicInteger                initialHandshakes  = new AtomicInteger();
        private final    AtomicInteger                restarts           = new AtomicInteger();
        private final    CompletableFuture<Void>      peerPrefaceEntered = new CompletableFuture<>();
        private final    CountDownLatch               releasePeerPreface = new CountDownLatch(1);
        private final    CountDownLatch               tlsInputEntered    = new CountDownLatch(1);
        private final    CountDownLatch               releaseTlsInput    = new CountDownLatch(1);
        private volatile boolean                      holdTlsInput;
        private final    AtomicInteger                tlsActiveCallbacks = new AtomicInteger();
        private volatile long                         tlsCallbackThread;
        private volatile boolean                      tlsCallbackReceive;
        private volatile SslContext                   sslContext;
        private final    AtomicInteger                tlsCallbacks       = new AtomicInteger();
        private final    boolean                      holdPeerPreface;
        private final    String                       version;
        private          HTTP2Client                  client;
        private          Server                       server;
        private final    Session                      session;
        private          NetChannel                   channel;
        private          NetListen                    listen;

        private Exchange(String version) throws Exception {
            this(version, false);
        }

        private Exchange(String version, boolean holdPeerPreface) throws Exception {
            this(version, holdPeerPreface, null);
        }

        private Exchange(String version, boolean holdPeerPreface, NetManager sharedManager) throws Exception {
            this.ownsManager = sharedManager == null;
            this.manager = this.ownsManager ? new NetManager() : sharedManager;
            this.version = version;
            this.holdPeerPreface = holdPeerPreface;

            try {
                if (netaServer) {
                    listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initialize, TcpProvider.newConfig());
                    client = new HTTP2Client();
                    client.setProtocols(List.of("h2"));
                    SslContextFactory.Client ssl = new SslContextFactory.Client();
                    ssl.setSslContext(tls.clientContext);
                    ssl.setIncludeProtocols(version);
                    // Deliberately permit the forbidden HTTP/2 peer action in the negative test.
                    ssl.setRenegotiationAllowed(true);
                    ssl.setEndpointIdentificationAlgorithm("HTTPS");
                    client.addBean(ssl);
                    client.start();
                    FuturePromise<Session> connected = new FuturePromise<>();
                    client.connect(ssl, new InetSocketAddress("localhost", listen.getListenPort()), listener(), connected);
                    session = connected.get(5, TimeUnit.SECONDS);
                    accepted.get(5, TimeUnit.SECONDS);
                } else {
                    server = new Server();
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(tls.serverContext);
                    ssl.setIncludeProtocols(version);
                    ssl.setRenegotiationAllowed(true);
                    ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                    RawHTTP2ServerConnectionFactory http2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener());
                    ServerConnector connector = new ServerConnector(server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, http2);
                    connector.setHost("127.0.0.1");
                    connector.setPort(0);
                    server.addConnector(connector);
                    server.start();
                    manager.connectSync(new InetSocketAddress("localhost", connector.getLocalPort()), this::initialize, TcpProvider.newConfig());
                    if (holdPeerPreface) {
                        peerPrefaceEntered.get(5, TimeUnit.SECONDS);
                        try {
                            assertFalse(accepted.isDone(), "session exposed before Jetty queued its initial SETTINGS");
                        } finally {
                            releasePeerPreface.countDown();
                        }
                    }
                    session = accepted.get(5, TimeUnit.SECONDS);
                }
                tlsEndpoint().getSslConnection().addListener(new Connection.Listener() {
                    @Override
                    public void onOpened(Connection connection) {
                    }

                    @Override
                    public void onClosed(Connection connection) {
                        peerClosed.complete(null);
                    }
                });
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initialize(ProtoBuildContext stack) {
            channel = (NetChannel) stack.getChannel();
            stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
            SslConfig ssl = tls.netaConfig(netaServer, "h2");
            ssl.setProtocols(new String[] { version });
            if (!netaServer) {
                ssl.setPeerHost("localhost");
                ssl.setEndpointAlgorithm("HTTPS");
            }
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            stack.addLast("ssl", limits, new SslDuplex(ssl) {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                    super.onInit(name, rcvSize, sndSize, context);
                    sslContext = context.context(SslContext.class);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
                    tlsCallbacks.incrementAndGet();
                    tlsCallbackThread = Thread.currentThread().getId();
                    tlsCallbackReceive = isRcv;
                    tlsActiveCallbacks.incrementAndGet();
                    try {
                        if (isRcv && holdTlsInput && rcvUp.hasMore()) {
                            awaitTlsInput();
                        }
                        return super.onMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                    } finally {
                        tlsActiveCallbacks.decrementAndGet();
                    }
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                    if (event.getData() instanceof SslHandshakeEvent start && ((SslHandshakeEvent) event.getData()).isStart()) {
                        (start.isInitial() ? initialHandshakes : restarts).incrementAndGet();
                        if (start.context() == context.context(SslContext.class) && start.context().isReady()) {
                            errors.add(new AssertionError("TLS ready at handshake start"));
                        }
                    }
                    return super.onEvent(context, event, isRcv);
                }
            });
            if (separate) {
                stack.addLastDecoder("frames-in", limits, new Http2FrameDecoder(netaServer));
                stack.addLastEncoder("frames-out", limits, new Http2FrameEncoder());
            } else {
                stack.addLast("frames", limits, new Http2FrameDuplex(netaServer));
            }
            if (!raw) {
                stack.addLast("objects", limits, new Http2ObjectDuplex(netaServer));
            }
            stack.addLastDecoder("application", limits, new ProtoHandler<Object, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    if (raw) {
                        if (!netaServer) {
                            context.sendData(new Http2Frame(PREFACE, 0, 0, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII)));
                        }
                        context.sendData(Http2Frame.settings(0, new byte[0]));
                    } else {
                        context.flush();
                    }
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof Http2GoawayEvent) {
                        localGoaway.complete(((Http2GoawayEvent) event.getData()).errorCode());
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    if (raw) {
                        while (src.hasMore()) {
                            Http2Frame frame = (Http2Frame) src.takeMessage();
                            if (frame.flags() == 0 && frame.type() == SETTINGS) {
                                context.sendData(Http2Frame.settings(1, new byte[0]));
                            } else if (frame.flags() == 0 && frame.type() == PING) {
                                context.sendData(new Http2Frame(PING, 1, 0, Arrays.copyOfRange(frame.payload(), frame.payloadOffset(), frame.payloadOffset() + frame.payloadLength())));
                            }
                        }
                    }
                    src.skipMessage(src.queueSize());
                    return ProtoStatus.Next;
                }
            });
        }

        private ServerSessionListener listener() {
            return new ServerSessionListener.Adapter() {
                @Override
                public Map<Integer, Integer> onPreface(Session session) {
                    if (!netaServer && holdPeerPreface) {
                        peerPrefaceEntered.complete(null);
                        try {
                            assertTrue(releasePeerPreface.await(5, TimeUnit.SECONDS), "preface gate was not released");
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(failure);
                        }
                    }
                    return null;
                }

                @Override
                public void onSettings(Session session, SettingsFrame frame) {
                    // Jetty queues its own preface only after onPreface returns.
                    if (!frame.isReply()) {
                        accepted.complete(session);
                    }
                }

                @Override
                public void onPing(Session session, PingFrame frame) {
                    if (frame.isReply()) {
                        pongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                    }
                }

                @Override
                public void onFailure(Session session, Throwable failure) {
                    peerErrors.add(failure);
                }

                @Override
                public void onGoAway(Session session, GoAwayFrame frame) {
                    goaways.add(frame.getError());
                }
            };
        }

        private SslConnection.DecryptedEndPoint tlsEndpoint() {
            return (SslConnection.DecryptedEndPoint) ((HTTP2Session) session).getEndPoint();
        }

        private void keyUpdateThenPing(long token) throws Exception {
            SSLEngine engine = tlsEndpoint().getSslConnection().getSSLEngine();
            assertEquals("TLSv1.3", engine.getSession().getProtocol());
            assertEquals("h2", engine.getApplicationProtocol());
            // Jetty serializes engine wrap/unwrap on its decrypted endpoint.
            synchronized (tlsEndpoint()) {
                assertEquals(SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, engine.getHandshakeStatus());
                engine.beginHandshake();
                assertEquals(SSLEngineResult.HandshakeStatus.NEED_WRAP, engine.getHandshakeStatus());
            }
            CompletableFuture<Void> sent = new CompletableFuture<>();
            tlsEndpoint().write(Callback.from(() -> sent.complete(null), sent::completeExceptionally), ByteBuffer.allocate(0));
            sent.get(5, TimeUnit.SECONDS);
            assertEquals(SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING, engine.getHandshakeStatus(), "peer must actually emit KeyUpdate");
            ping(token);
        }

        private void assertHealthy() {
            assertTrue(errors.isEmpty(), errors.toString());
            assertTrue(peerErrors.isEmpty(), peerErrors.toString());
            assertFalse(session.isClosed());
            assertFalse(channel.isClose());
            assertTrue(sslContext.isReady());
            assertEquals("TLSv1.3", sslContext.getProtocol());
            assertEquals(1, initialHandshakes.get());
            assertEquals(0, restarts.get());
        }

        private void ping(long token) throws Exception {
            long started = System.nanoTime();
            try {
                sendPing(token).get(5, TimeUnit.SECONDS);
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new AssertionError(pingDiagnostics("write", token, System.nanoTime() - started), failure);
            }
            awaitPong(token, 5, TimeUnit.SECONDS);
        }

        private CompletableFuture<Void> sendPing(long token) {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            session.ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), Callback.from(() -> sent.complete(null), sent::completeExceptionally));
            return sent;
        }

        private void awaitPong(long token, long timeout, TimeUnit unit) throws InterruptedException {
            long started = System.nanoTime();
            Long pong;
            try {
                pong = pongs.poll(timeout, unit);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new AssertionError(pingDiagnostics("reply-interrupted", token, System.nanoTime() - started), failure);
            }
            if (!Long.valueOf(token).equals(pong)) {
                fail(pingDiagnostics("reply", token, System.nanoTime() - started) + "\nactualPong=" + pong);
            }
        }

        private void awaitTlsInput() throws IOException {
            tlsInputEntered.countDown();
            try {
                if (!releaseTlsInput.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("TLS input gate was not released");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException("TLS input gate interrupted", failure);
            }
        }

        private String pingDiagnostics(String phase, long token, long elapsedNanos) {
            // Capture before cleanup without taking the potentially stalled channel/engine locks.
            StringBuilder report = new StringBuilder("HTTP/2 PING failure; phase=").append(phase).append("; token=").append(token).append("; elapsedNanos=").append(elapsedNanos).append("; version=").append(version).append("; netaServer=").append(netaServer).append("; oneSlot=").append(oneSlot).append("; raw=").append(raw).append("; separate=").append(separate).append("; channelId=").append(channel.getChannelId()).append("; channelClosed=").append(channel.isClose()).append("; receivedBytes=").append(channel.getRcvBytes()).append("; sentBytes=").append(channel.getSndBytes())
                    .append("; tlsReady=").append(sslContext != null && sslContext.isReady()).append("; tlsCallbacks=").append(tlsCallbacks.get()).append("; tlsCallbackActive=").append(tlsActiveCallbacks.get() > 0).append("; tlsCallbackThread=").append(tlsCallbackThread).append("; tlsCallbackReceive=").append(tlsCallbackReceive).append("; handshakes=").append(initialHandshakes.get()).append("; restarts=").append(restarts.get()).append("; peerSettingsReceived=").append(accepted.isDone()).append("; peerClosed=").append(peerClosed.isDone()).append("; errors=").append(errors)
                    .append("; peerErrors=").append(peerErrors).append("; goaways=").append(goaways);
            for (ThreadInfo thread : ManagementFactory.getThreadMXBean().dumpAllThreads(true, true, 64)) {
                if (thread == null) {
                    continue;
                }

                report.append("\nThread ").append(thread.getThreadId()).append(' ').append(thread.getThreadName()).append(' ').append(thread.getThreadState()).append(" lock=").append(thread.getLockName()).append(" owner=").append(thread.getLockOwnerId()).append(" lockedMonitors=").append(Arrays.toString(thread.getLockedMonitors())).append(" lockedSynchronizers=").append(Arrays.toString(thread.getLockedSynchronizers()));
                for (StackTraceElement frame : thread.getStackTrace())
                    report.append("\n    at ").append(frame);
            }

            return report.toString();
        }

        @Override
        public void close() throws Exception {
            releasePeerPreface.countDown();
            releaseTlsInput.countDown();
            try {
                if (ownsManager) {
                    manager.shutdown();
                } else {
                    if (channel != null) {
                        channel.closeNow();
                    }
                    if (listen != null) {
                        listen.close();
                    }
                }
            } finally {
                if (client != null) {
                    client.stop();
                }
                if (server != null) {
                    server.stop();
                }
            }
        }
    }
}
