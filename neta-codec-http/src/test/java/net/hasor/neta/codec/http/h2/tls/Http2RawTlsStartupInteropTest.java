/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.net.ssl.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.AbstractHttpTest;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},split={1},netaServer={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2RawTlsStartupInteropTest extends AbstractHttpTest {
    private static final byte[] PREFACE  = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SETTINGS = new byte[] { 0, 0, 0, 4, 0, 0, 0, 0, 0 };

    public static Collection<Object[]> parameters() {
        Collection<Object[]> values = new ArrayList<>();
        for (String version : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean split : new boolean[] { false, true }) {
                for (boolean server : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true }) {
                        values.add(new Object[] { version, split, server, oneSlot });
                    }
                }
            }
        }

        return values;
    }

    private final String  version;
    private final boolean split;
    private final boolean netaServer;
    private final boolean oneSlot;

    public Http2RawTlsStartupInteropTest(String version, boolean split, boolean netaServer, boolean oneSlot) {
        this.version = version;
        this.split = split;
        this.netaServer = netaServer;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedSettingsResumeAfterHandshakeWithoutAnObjectCodec() throws Exception {
        verifyStartup(false, true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerHandshakeBeforeEitherPrefaceAllowsHttp2Startup() throws Exception {
        verifyStartup(true, true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void prematurePrefaceDuringRenegotiationIsRejectedWithoutStalling() throws Exception {
        verifyStartup(true, false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aSinglePrematureOctetDoesNotWaitForTheRestOfThePreface() throws Exception {
        verifyStartup(true, false, true);
    }

    private static void releaseObserved(Set<ByteBuf> observed) {
        synchronized (observed) {
            observed.forEach(ByteBuf::release);
            observed.clear();
        }
    }

    private void verifyStartup(boolean restartBeforePreface, boolean waitForCompletion, boolean singleOctet) throws Exception {
        InteropTls tls = new InteropTls();
        SslConfig config = tls.netaConfig(netaServer, "h2");
        config.setProtocols(new String[] { version });
        boolean authenticateOnRestart = !netaServer && restartBeforePreface && waitForCompletion && StringUtils.equals("TLSv1.2", version);
        if (authenticateOnRestart) {
            // The loopback key is trusted by the peer in either TLS role.
            config.setSslContext(tls.serverContext);
        }
        if (!netaServer) {
            config.setPeerHost("localhost");
            config.setEndpointAlgorithm("HTTPS");
        }

        ProtoConfig limits = new ProtoConfig();
        if (oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }

        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        AtomicInteger handshakes = new AtomicInteger();
        AtomicInteger restarts = new AtomicInteger();
        AtomicInteger rejections = new AtomicInteger();
        Set<ByteBuf> observed = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
        Consumer<ByteBuf> observe = buffer -> {
            synchronized (observed) {
                // Pin the observed lifetime so a recycled object cannot masquerade as a leak.
                if (buffer != ByteBuf.EMPTY && observed.add(buffer)) {
                    buffer.retain();
                }
            }
        };
        CompletableFuture<Long> rejected = new CompletableFuture<>();
        CompletableFuture<Void> closed = new CompletableFuture<>();
        CompletableFuture<Http2Frame> received = new CompletableFuture<>();

        ByteBufAllocator allocator = new BasicByteBufAllocator(false, 4096, 4096) {
            @Override
            public boolean isDirect() {
                return false;
            }

            @Override
            public ByteBuffer jvmBuffer(int capacity) {
                return ByteBuffer.allocate(capacity);
            }
        };

        NetConfig netConfig = new NetConfig();
        netConfig.setBufAllocator(allocator);
        NetManager manager = new NetManager(netConfig);
        Thread peerReader = null;
        SSLServerSocket peerListener = null;

        try {
            ProtoInitializer initializer = stack -> {
                stack.getChannel().subscribe(payload -> payload.getError() != null, payload -> errors.add(payload.getError()));
                stack.addLast("ssl", limits, new SslDuplex(config) {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            handshakes.incrementAndGet();
                        }
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isStart() && !((SslHandshakeEvent) event.getData()).isInitial()) {
                            restarts.incrementAndGet();
                        }
                        return super.onEvent(context, event, isRcv);
                    }
                });
                if (split) {
                    stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(netaServer) {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
                            src.peekEachMessage(observe);
                            return super.onMessage(context, src, dst);
                        }
                    });
                    stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
                } else {
                    stack.addLast("frame", limits, new Http2FrameDuplex(netaServer) {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<Http2Frame> rcvDown, ProtoRcvQueue<Http2Frame> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws Throwable {
                            if (isRcv) {
                                rcvUp.peekEachMessage(observe);
                            }
                            return super.onMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                        }
                    });
                }
                stack.addLastDecoder("application", limits, new ProtoHandler<Http2Frame, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        if (!restartBeforePreface) {
                            AbstractHttp2Test.sendInitialSettings(context, netaServer, errors);
                        }
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            Http2Frame frame = src.takeMessage();
                            received.complete(frame);
                            if (frame.type() == 4 && frame.flags() == 0) {
                                if (restartBeforePreface) {
                                    // Keep SETTINGS and its ACK in the same inbound traversal.
                                    if (!netaServer) {
                                        context.sendData(new Http2Frame(-1, 0, 0, PREFACE));
                                    }
                                    context.sendData(Http2Frame.settings(0, new byte[0]));
                                }
                                context.sendData(Http2Frame.settingsAck());
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2GoawayEvent failure) {
                            if (!failure.isRemote()) {
                                rejections.incrementAndGet();
                                rejected.complete(failure.errorCode());
                            }
                        }
                        return true;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed.complete(null);
                    }
                });
            };
            SSLSocket connected;
            if (netaServer) {
                NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
                connected = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", listener.getListenPort());
            } else {
                peerListener = (SSLServerSocket) tls.serverContext.getServerSocketFactory().createServerSocket();
                peerListener.bind(new InetSocketAddress("127.0.0.1", 0));
                peerListener.setSoTimeout(5000);
                manager.connectSync(peerListener.getLocalSocketAddress(), initializer, TcpProvider.newConfig());
                connected = (SSLSocket) peerListener.accept();
            }
            try (SSLSocket peer = connected) {
                peer.setSoTimeout(5000);
                SSLParameters parameters = peer.getSSLParameters();
                parameters.setProtocols(new String[] { version });
                parameters.setApplicationProtocols(new String[] { "h2" });
                if (netaServer) {
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                }
                peer.setSSLParameters(parameters);
                LinkedBlockingQueue<String> peerHandshakes = new LinkedBlockingQueue<>();
                peer.addHandshakeCompletedListener(event -> peerHandshakes.add(event.getSession().getProtocol()));
                peer.startHandshake();

                assertEquals(version, peerHandshakes.poll(5, TimeUnit.SECONDS));
                assertEquals(version, peer.getSession().getProtocol());
                assertEquals("h2", peer.getApplicationProtocol());
                byte[] expectedPreface = netaServer ? SETTINGS : ByteBuffer.allocate(PREFACE.length + SETTINGS.length).put(PREFACE).put(SETTINGS).array();
                FutureTask<byte[]> peerSettings = null;
                if (restartBeforePreface) {
                    if (authenticateOnRestart) {
                        assertThrows(SSLPeerUnverifiedException.class, () -> peer.getSession().getPeerCertificates());
                        peer.setNeedClientAuth(true);
                    }

                    // TLS 1.2 can renegotiate before the preface; TLS 1.3 performs a KeyUpdate instead.
                    peer.startHandshake();
                    if (waitForCompletion && StringUtils.equals(version, "TLSv1.2")) {
                        // SSLSocket renegotiation needs reads and may return before completion.
                        peerSettings = new FutureTask<>(() -> peer.getInputStream().readNBytes(expectedPreface.length));
                        peerReader = new Thread(peerSettings, "http2-pre-preface-peer-reader");
                        peerReader.start();
                        assertEquals(version, peerHandshakes.poll(5, TimeUnit.SECONDS), "peer must finish renegotiation before sending its preface");
                        if (authenticateOnRestart) {
                            assertEquals(peer.getSession().getLocalCertificates()[0], peer.getSession().getPeerCertificates()[0]);
                        }
                    }
                } else {
                    // The peer sends no HTTP bytes until the pre-handshake queued SETTINGS arrives.
                    assertArrayEquals(expectedPreface, peer.getInputStream().readNBytes(expectedPreface.length));
                }
                if (singleOctet) {
                    peer.getOutputStream().write(netaServer ? PREFACE[0] : SETTINGS[0]);
                    peer.getOutputStream().flush();
                    if (StringUtils.equals(version, "TLSv1.3")) {
                        if (netaServer) {
                            peer.getOutputStream().write(PREFACE, 1, PREFACE.length - 1);
                            peer.getOutputStream().write(SETTINGS);
                        } else {
                            peer.getOutputStream().write(SETTINGS, 1, SETTINGS.length - 1);
                        }
                    }
                } else {
                    if (netaServer) {
                        peer.getOutputStream().write(PREFACE);
                    }
                    peer.getOutputStream().write(SETTINGS);
                }
                peer.getOutputStream().flush();
                if (restartBeforePreface && !waitForCompletion && StringUtils.equals(version, "TLSv1.2")) {
                    try {
                        assertEquals(-1, peer.getInputStream().read(), "premature preface must close without HTTP output");
                    } catch (SSLException | SocketException expected) {
                        // Forced closure during the peer's incomplete handshake can fail at TLS or TCP.
                    }
                    assertEquals(1L, rejected.get(5, TimeUnit.SECONDS).longValue());
                    closed.get(5, TimeUnit.SECONDS);

                    assertEquals(1, rejections.get());
                    assertEquals(1, handshakes.get());
                    assertEquals(1, restarts.get());
                    assertFalse(received.isDone(), "premature frames reached the application");
                    assertFalse(observed.isEmpty(), "no early plaintext observed");
                    assertTrue(waitUntil(() -> {
                        synchronized (observed) {
                            return observed.stream().allMatch(buffer -> buffer.refCnt() == 1);
                        }
                    }, 5000), "pipeline retained rejected input");
                    releaseObserved(observed);

                    assertTrue(waitUntil(() -> allocator.metric().heapActiveAllocations() == 0 && allocator.metric().directActiveAllocations() == 0, 5000), "connection buffers retained: " + allocator.metric());
                    assertTrue(errors.isEmpty(), errors.toString());
                    return;
                }

                if (restartBeforePreface) {
                    byte[] settings = peerSettings == null ? peer.getInputStream().readNBytes(expectedPreface.length) : peerSettings.get(5, TimeUnit.SECONDS);
                    assertArrayEquals(expectedPreface, settings);
                }

                assertArrayEquals(new byte[] { 0, 0, 0, 4, 1, 0, 0, 0, 0 }, peer.getInputStream().readNBytes(9));
                assertEquals(4, received.get(5, TimeUnit.SECONDS).type());
                assertEquals(restartBeforePreface && StringUtils.equals(version, "TLSv1.2") ? 2 : 1, handshakes.get());
                assertEquals(restartBeforePreface && StringUtils.equals(version, "TLSv1.2") ? 1 : 0, restarts.get());
                assertEquals(0, rejections.get());
                assertTrue(errors.isEmpty(), errors.toString());
            }
        } finally {
            try {
                manager.shutdown();
            } finally {
                try {
                    if (peerListener != null) {
                        peerListener.close();
                    }
                    if (peerReader != null) {
                        peerReader.join(5000);
                        assertFalse(peerReader.isAlive(), "peer read task leaked");
                    }
                } finally {
                    releaseObserved(observed);
                }
            }
        }
    }
}
