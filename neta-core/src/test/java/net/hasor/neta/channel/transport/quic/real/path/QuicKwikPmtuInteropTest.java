/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.*;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicDatagramChannel;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.DatagramSocketFactory;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikPmtuInteropTest {
    private static final String KWIK_SERVER_MIGRATION = "tech.kwik.server.connection-migration.enabled";

    enum Scenario {
        PROBE,
        LOST_PROBE,
        LARGE_BLACKHOLE,
        BASE_BLACKHOLE,
        MIGRATED_BASE_BLACKHOLE,
        PEER_LIMIT
    }

    @ParameterizedTest
    @CsvSource({ "false,V1,PROBE", "true,V1,PROBE", "false,V2,PROBE", "true,V2,PROBE", "false,V1,LOST_PROBE", "true,V1,LOST_PROBE", "false,V2,LOST_PROBE", "true,V2,LOST_PROBE", "false,V1,LARGE_BLACKHOLE", "true,V1,LARGE_BLACKHOLE", "false,V2,LARGE_BLACKHOLE", "true,V2,LARGE_BLACKHOLE", "false,V1,BASE_BLACKHOLE", "true,V1,BASE_BLACKHOLE", "false,V2,BASE_BLACKHOLE", "true,V2,BASE_BLACKHOLE", "false,V1,PEER_LIMIT", "true,V1,PEER_LIMIT", "false,V2,PEER_LIMIT", "true,V2,PEER_LIMIT" })
    void pathProbeControlsWhetherLargerDatagramsCanBeSent(boolean netaServer, QuicVersion version, Scenario scenario) throws Exception {
        exercisePath(netaServer, version, scenario);
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void abandonsBlackholedMigratedPathAndReturnsToOriginalUdpPort(QuicVersion version) throws Exception {
        String previous = System.getProperty(KWIK_SERVER_MIGRATION);
        System.setProperty(KWIK_SERVER_MIGRATION, "true");
        try {
            exercisePath(false, version, Scenario.MIGRATED_BASE_BLACKHOLE);
        } finally {
            if (previous == null) {
                System.clearProperty(KWIK_SERVER_MIGRATION);
            } else {
                System.setProperty(KWIK_SERVER_MIGRATION, previous);
            }
        }
    }

    private void exercisePath(boolean netaServer, QuicVersion version, Scenario scenario) throws Exception {
        boolean migrate = scenario == Scenario.MIGRATED_BASE_BLACKHOLE;
        var accepted = new CompletableFuture<ServerConnectionImpl>();
        boolean peerLimit = scenario == Scenario.PEER_LIMIT;
        int udpLimit = 1220;
        var connected = new CompletableFuture<QuicChannel>();
        var config = KwikEndpoints.config(version, netaServer).setTpInitialDatagramFrameMaxData(65535);
        var trace = new PmtuTrace();
        if (peerLimit) {
            trace.sentParameters = new TransportParameterTrace(version, netaServer ? Role.Client : Role.Server);
        }
        var manager = new NetManager();
        try (var socket = new ProbeSocket()) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    }, config);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    var builder = pmtuClient("127.0.0.1", listener.getListenPort(), version, socket, trace);
                    if (peerLimit) {
                        builder.maxUdpPayloadSize(udpLimit);
                    }
                    client = builder.build();
                    client.connect();
                    channel = connected.get(8, TimeUnit.SECONDS);
                } else {
                    if (migrate || peerLimit) {
                        server = KwikTransportPeer.open(socket, version, parameters -> {
                            if (peerLimit)
                                parameters.setMaxUdpPayloadSize(udpLimit);
                        }, trace);
                    } else {
                        server = KwikEndpoints.server(socket, version, trace);
                    }
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                        @Override
                        public ApplicationProtocolConnection createConnection(String alpn, QuicConnection peer) {
                            accepted.complete((ServerConnectionImpl) peer);
                            return new ApplicationProtocolConnection() {
                            };
                        }

                        @Override
                        public boolean enableDatagramExtension() {
                            return true;
                        }
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, config).get(8, TimeUnit.SECONDS);
                }
                boolean df = QuicPathTestSupport.verifyFragmentationOption(channel);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var original = (InetSocketAddress) channel.getLocalAddr();
                int migratedPort = -1;
                if (migrate) {
                    socket.coordinateMigration(accepted.get(3, TimeUnit.SECONDS), trace.validation);
                    channel.migrate().get(5, TimeUnit.SECONDS);
                    var active = (InetSocketAddress) channel.getLocalAddr();
                    migratedPort = active.getPort();
                    assertNotEquals(original, active);
                    trace.validation.await(active);
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                }
                var datagram = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                if (peerLimit) {
                    assertEquals(udpLimit, trace.sentParameters.awaitParameters().getMaxUdpPayloadSize());
                    socket.dropFromSize = udpLimit + 1;
                    assertDatagramRejected(datagram.sendData(ByteBuf.wrap(new byte[1210])));
                    datagram.sendData(ByteBuf.wrap(new byte[1000])).get(3, TimeUnit.SECONDS);
                    assertEquals(1000, trace.small.get(4, TimeUnit.SECONDS));
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    assertTrue(socket.dropped.isEmpty());
                    assertFalse(trace.observedProbe());
                    assertTrue(trace.large.isEmpty());
                    return;
                }
                boolean dropInitialProbe = scenario == Scenario.LOST_PROBE;
                if (dropInitialProbe) {
                    socket.dropFromSize = 1201;
                }
                var large = datagram.sendData(ByteBuf.wrap(new byte[1210]));
                if (!df || dropInitialProbe) {
                    assertDatagramRejected(large);
                    assertSmallDatagramUsable(channel, datagram, trace);
                    assertEquals(df ? 3 : 0, socket.dropped.size());
                    assertFalse(trace.probe.isDone());
                    assertTrue(trace.large.isEmpty());
                    return;
                }

                int probe = trace.probe.get(8, TimeUnit.SECONDS);
                assertTrue(probe > 1200 && probe <= 1452);
                large.get(5, TimeUnit.SECONDS);
                int size = receivedLargeDatagram(trace);
                assertTrue(size > 1200 && size <= 1452);
                if (scenario == Scenario.PROBE) {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    return;
                }

                boolean baseBlackhole = migrate || scenario == Scenario.BASE_BLACKHOLE;
                trace.trackFallback = true;
                socket.dropSourcePort = migratedPort;
                socket.dropFromSize = baseBlackhole ? 1200 : 1201;
                datagram.sendData(ByteBuf.wrap(new byte[1210])).get(3, TimeUnit.SECONDS);
                Integer droppedDatagram = socket.dropped.poll(5, TimeUnit.SECONDS);
                assertNotNull(droppedDatagram);
                assertTrue(droppedDatagram > 1200);
                for (int i = 0; i < 4; i++) {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                }
                if (baseBlackhole) {
                    for (int round = 1; round <= 3; round++) {
                        assertEquals(1200, socket.baseDrops.poll(12, TimeUnit.SECONDS));
                        trace.expectControlAck();
                        try {
                            channel.ping(3000).get(4, TimeUnit.SECONDS);
                        } catch (ExecutionException failure) {
                            if (round != 3) {
                                throw failure;
                            }
                        }
                        trace.controlAck.get(5, TimeUnit.SECONDS);
                    }
                    if (migrate) {
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (!original.equals(channel.getLocalAddr()) && !channel.isClose() && System.nanoTime() < deadline) {
                            Thread.sleep(5);
                        }
                        assertEquals(original, channel.getLocalAddr());
                        assertFalse(channel.isClose());
                        socket.captureDatagramSource = true;
                        datagram.sendData(ByteBuf.wrap(new byte[1000])).get(3, TimeUnit.SECONDS);
                        assertEquals(1000, trace.small.get(4, TimeUnit.SECONDS));
                        assertEquals(original.getPort(), socket.datagramSource.get(4, TimeUnit.SECONDS));
                        channel.ping(3000).get(4, TimeUnit.SECONDS);
                        assertFalse(trace.closeCode.isDone());
                    } else {
                        assertEquals(16L, trace.closeCode.get(8, TimeUnit.SECONDS));
                    }
                    assertTrue(socket.baseDrops.isEmpty());
                } else {
                    assertDatagramRejected(datagram.sendData(ByteBuf.wrap(new byte[1210])));
                    assertEquals(List.of(probe, probe, probe), List.copyOf(socket.dropped));
                    assertEquals(1200, trace.baseProbe.get(5, TimeUnit.SECONDS));
                    assertSmallDatagramUsable(channel, datagram, trace);
                }
            } finally {
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    server.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void separatelyBoundLocalAddressesKeepIndependentPathMtu(QuicVersion version) throws Exception {
        var accepted = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setTpInitialDatagramFrameMaxData(65535);
        var manager = new NetManager();
        try (var primarySocket = new ProbeSocket(); var secondarySocket = new ProbeSocket()) {
            var primary = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(primary, accepted::add);
            int port = primary.getListenPort();
            var secondary = new InetSocketAddress("127.0.0.2", port);
            var secondaryListener = manager.bind(secondary, ctx -> {
            }, settings);
            KwikEndpoints.onConnection(secondaryListener, accepted::add);
            var primaryTrace = new PmtuTrace();
            var secondaryTrace = new PmtuTrace();
            var firstPeer = pmtuClient("127.0.0.1", port, version, primarySocket, primaryTrace).build();
            var secondPeer = pmtuClient("127.0.0.2", port, version, secondarySocket, secondaryTrace).build();
            try {
                firstPeer.connect();
                var first = accepted.poll(8, TimeUnit.SECONDS);
                assertNotNull(first);
                assertEquals(new InetSocketAddress("127.0.0.1", port), first.getLocalAddr());
                var firstDatagram = first.openDatagramChannel().get(3, TimeUnit.SECONDS);
                boolean df = QuicPathTestSupport.verifyFragmentationOption(first);
                var large = firstDatagram.sendData(ByteBuf.wrap(new byte[1210]));
                if (df) {
                    primaryTrace.probe.get(8, TimeUnit.SECONDS);
                    large.get(5, TimeUnit.SECONDS);
                    receivedLargeDatagram(primaryTrace);
                } else {
                    assertDatagramRejected(large);
                }

                secondPeer.connect();
                var second = accepted.poll(8, TimeUnit.SECONDS);
                assertNotNull(second);
                assertEquals(secondary, second.getLocalAddr());
                assertEquals(df, QuicPathTestSupport.verifyFragmentationOption(second));
                var secondDatagram = second.openDatagramChannel().get(3, TimeUnit.SECONDS);
                secondarySocket.dropFromSize = 1201;
                assertDatagramRejected(secondDatagram.sendData(ByteBuf.wrap(new byte[1210])));
                assertTrue(secondaryTrace.large.isEmpty());
                if (df) {
                    assertEquals(3, secondarySocket.dropped.size());
                    firstDatagram.sendData(ByteBuf.wrap(new byte[1210])).get(3, TimeUnit.SECONDS);
                    receivedLargeDatagram(primaryTrace);
                }
                secondDatagram.sendData(ByteBuf.wrap(new byte[1000])).get(3, TimeUnit.SECONDS);
                assertEquals(1000, secondaryTrace.small.get(4, TimeUnit.SECONDS));
                first.ping(3000).get(4, TimeUnit.SECONDS);
                second.ping(3000).get(4, TimeUnit.SECONDS);
            } finally {
                firstPeer.close();
                secondPeer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void serverReprobesAfterClientPortChangesAndReturnsToOriginalPath(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var accepted = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setTpInitialDatagramFrameMaxData(65535);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, accepted::complete);
            var trace = new PmtuTrace();
            try (var original = new ProbeSocket(); var rebound = new ProbeSocket(); var sockets = new ProbeSocketFactory(original, rebound)) {
                var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).socketFactory(sockets).logger(trace).enableDatagramExtension().build();
                try {
                    peer.connect();
                    var channel = accepted.get(8, TimeUnit.SECONDS);
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    var datagram = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                    var initial = datagram.sendData(ByteBuf.wrap(new byte[1210]));
                    if (!QuicPathTestSupport.verifyFragmentationOption(channel)) {
                        assertDatagramRejected(initial);
                        assertFalse(trace.probe.isDone());
                        assertSmallDatagramUsable(channel, datagram, trace);
                        return;
                    }
                    assertTrue(trace.probe.get(8, TimeUnit.SECONDS) > 1200);
                    initial.get(5, TimeUnit.SECONDS);
                    original.assertReceivedSize(receivedLargeDatagram(trace));

                    trace.expectNewProbe();
                    rebound.dropFromSize = 1201;
                    int originalPort = original.getLocalPort();
                    peer.addLocalAddress(null);
                    peer.changeAddress(rebound.getLocalPort());
                    // The public address change closes the old socket. Keep the same UDP path
                    // available for responses and eventual fallback by binding that port again.
                    peer.addLocalAddress(originalPort);
                    var fallback = sockets.fallback;
                    peer.ping();
                    awaitRemotePort(channel, rebound.getLocalPort());
                    var next = datagram.sendData(ByteBuf.wrap(new byte[1210]));
                    assertNotNull(rebound.dropped.poll(5, TimeUnit.SECONDS), "new path did not probe");
                    Thread.sleep(250);
                    assertFalse(next.isDone(), "an ACK on the original path cannot authorize a large DATAGRAM on the rebound path");
                    assertFalse(trace.probe.isDone());
                    assertTrue(trace.large.isEmpty());
                    rebound.dropFromSize = Integer.MAX_VALUE;
                    assertTrue(trace.probe.get(8, TimeUnit.SECONDS) > 1200);
                    next.get(5, TimeUnit.SECONDS);
                    rebound.assertReceivedSize(receivedLargeDatagram(trace));
                    channel.ping(3000).get(4, TimeUnit.SECONDS);

                    trace.expectNewProbe();
                    fallback.deliveredLarge.clear();
                    rebound.dropFromSize = 1200;
                    datagram.sendData(ByteBuf.wrap(new byte[1210])).get(3, TimeUnit.SECONDS);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (((InetSocketAddress) channel.getRemoteAddr()).getPort() != originalPort && System.nanoTime() < deadline) {
                        try {
                            channel.ping(300).get(1, TimeUnit.SECONDS);
                        } catch (ExecutionException failure) {
                            if (!(failure.getCause() instanceof java.net.SocketTimeoutException)) {
                                throw failure;
                            }
                        }
                        Thread.sleep(100);
                    }
                    awaitRemotePort(channel, originalPort);
                    peer.changeAddress(originalPort);
                    assertEquals(3, rebound.baseDrops.size());
                    datagram.sendData(ByteBuf.wrap(new byte[1210])).get(5, TimeUnit.SECONDS);
                    assertTrue(trace.probe.get(5, TimeUnit.SECONDS) > 1200);
                    fallback.assertReceivedSize(receivedLargeDatagram(trace));
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void awaitRemotePort(QuicChannel channel, int port) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (((InetSocketAddress) channel.getRemoteAddr()).getPort() != port && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(port, ((InetSocketAddress) channel.getRemoteAddr()).getPort());
    }

    private static QuicClientConnectionImpl.ExtendedBuilder pmtuClient(String address, int port, QuicVersion version, ProbeSocket socket, PmtuTrace trace) throws Exception {
        var builder = KwikEndpoints.extendedClient(port, version);
        builder.proxy(address).socketFactory(dest -> socket).logger(trace).enableDatagramExtension();
        return builder;
    }

    private static int receivedLargeDatagram(PmtuTrace trace) throws InterruptedException {
        Integer length = trace.large.poll(5, TimeUnit.SECONDS);
        assertNotNull(length, "large DATAGRAM did not reach the independent peer");
        return length;
    }

    private static void assertDatagramRejected(Future<?> write) {
        var failure = assertThrows(ExecutionException.class, () -> write.get(12, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("maximum UDP payload"), failure::toString);
    }

    private static void assertSmallDatagramUsable(QuicChannel channel, QuicDatagramChannel datagram, PmtuTrace trace) throws Exception {
        datagram.sendData(ByteBuf.wrap(new byte[10])).get(3, TimeUnit.SECONDS);
        assertEquals(10, trace.small.get(4, TimeUnit.SECONDS));
        channel.ping(3000).get(4, TimeUnit.SECONDS);
    }

    private static final class ProbeSocketFactory implements DatagramSocketFactory, AutoCloseable {
        private final ProbeSocket original;
        private final ProbeSocket rebound;
        private       boolean     originalAssigned;
        private       ProbeSocket fallback;

        ProbeSocketFactory(ProbeSocket original, ProbeSocket rebound) {
            this.original = original;
            this.rebound = rebound;
        }

        @Override
        public DatagramSocket createSocket(InetAddress destination) {
            if (originalAssigned)
                return rebound;
            originalAssigned = true;
            return original;
        }

        @Override
        public DatagramSocket createSocket(InetAddress destination, Integer localPort) throws SocketException {
            if (localPort == null)
                return createSocket(destination);
            fallback = new ProbeSocket(localPort);
            return fallback;
        }

        @Override
        public void close() {
            if (fallback != null)
                fallback.close();
        }
    }

    private static final class ProbeSocket extends KwikMigrationSocket {
        volatile int                          dropFromSize   = Integer.MAX_VALUE;
        volatile int                          dropSourcePort = -1;
        volatile boolean                      captureDatagramSource;
        final    CompletableFuture<Integer>   datagramSource = new CompletableFuture<>();
        final    LinkedBlockingQueue<Integer> dropped        = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Integer> baseDrops      = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Integer> deliveredLarge = new LinkedBlockingQueue<>();

        ProbeSocket() throws IOException {
            super(false);
        }

        ProbeSocket(int port) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", port));
        }

        void assertReceivedSize(int expected) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            for (; ; ) {
                Integer size = deliveredLarge.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull(size, "missing " + expected + "-byte datagram on local port " + getLocalPort());
                if (size == expected) {
                    return;
                }
            }
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            int capacity = packet.getLength();
            do {
                packet.setLength(capacity);
                super.receive(packet);
                boolean shortHeader = (packet.getData()[packet.getOffset()] & 0x80) == 0;
                if (!shortHeader || packet.getLength() < dropFromSize || (dropSourcePort != -1 && dropSourcePort != packet.getPort())) {
                    if (shortHeader && packet.getLength() > 1200) {
                        deliveredLarge.add(packet.getLength());
                    }
                    if (captureDatagramSource && shortHeader && packet.getLength() > 1000 && packet.getLength() < 1200) {
                        datagramSource.complete(packet.getPort());
                    }
                    return;
                }
                dropped.add(packet.getLength());
                if (packet.getLength() == 1200) {
                    baseDrops.add(1200);
                }
            } while (true);
        }
    }

    private static final class PmtuTrace extends NullLogger {
        private final KwikPathValidationTrace validation = new KwikPathValidationTrace();

        @Override
        public void info(String message) {
            validation.info(message);
        }

        private final Map<Long, Integer> probes = new HashMap<>();
        TransportParameterTrace sentParameters;

        synchronized boolean observedProbe() {
            return !probes.isEmpty();
        }

        private final Map<Long, Integer>           fallbackPackets = new HashMap<>();
        volatile      boolean                      trackFallback;
        volatile      CompletableFuture<Void>      controlAck      = new CompletableFuture<>();
        final         CompletableFuture<Integer>   baseProbe       = new CompletableFuture<>();
        final         CompletableFuture<Long>      closeCode       = new CompletableFuture<>();
        volatile      CompletableFuture<Integer>   probe           = new CompletableFuture<>();
        final         LinkedBlockingQueue<Integer> large           = new LinkedBlockingQueue<>();
        final         CompletableFuture<Integer>   small           = new CompletableFuture<>();

        synchronized void expectNewProbe() {
            probes.clear();
            large.clear();
            probe = new CompletableFuture<>();
        }

        synchronized void expectControlAck() {
            fallbackPackets.clear();
            controlAck = new CompletableFuture<>();
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(PingFrame.class::isInstance)) {
                int size = packet.getSize();
                if (size > 1200 && packet.getFrames().stream().allMatch(frame -> frame instanceof PingFrame || frame instanceof Padding)) {
                    probes.put(packet.getPacketNumber(), size);
                } else if (trackFallback && size <= 1200) {
                    fallbackPackets.put(packet.getPacketNumber(), size);
                }
            }
            for (var frame : packet.getFrames()) {
                if (frame instanceof ConnectionCloseFrame close) {
                    closeCode.complete(close.getErrorCode());
                } else if (frame instanceof DatagramFrame datagramFrame) {
                    int length = datagramFrame.getData().length;
                    if (length == 1210) {
                        large.add(packet.getSize());
                    } else {
                        small.complete(length);
                    }
                }
            }
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (sentParameters != null) {
                    sentParameters.received(time, 0, packet);
                }
                if (packet instanceof ShortHeaderPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof AckFrame ack) {
                            ack.getAckedPacketNumbers().map(probes::get).filter(java.util.Objects::nonNull).findFirst().ifPresent(probe::complete);
                            ack.getAckedPacketNumbers().map(fallbackPackets::remove).filter(java.util.Objects::nonNull).forEach(size -> {
                                if (size == 1200) {
                                    baseProbe.complete(size);
                                } else {
                                    controlAck.complete(null);
                                }
                            });
                        }
                    }
                }
            }
        }
    }
}
