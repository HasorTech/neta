/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdManager;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.QuicPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikRebindingInteropTest {
    enum Move {
        PORT,
        IP,
        NO_SPARE,
        DISABLED
    }

    @ParameterizedTest
    @CsvSource({ "V1,PORT", "V2,PORT", "V1,IP", "V2,IP", "V1,NO_SPARE", "V2,NO_SPARE", "V1,DISABLED", "V2,DISABLED" })
    void validatesNewAddressAfterOldSocketCloses(QuicVersion version, Move move) throws Exception {
        var manager = new NetManager();
        var ready = new CompletableFuture<QuicChannel>();
        var samples = new LinkedBlockingQueue<Estimate>();
        var trace = new RebindingTrace(version);
        if (move == Move.DISABLED)
            trace.offer = new TransportParameterTrace(version, Role.Client, true);
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        try (var old = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var next = new DatagramSocket(new InetSocketAddress(move == Move.IP ? "127.0.0.2" : "127.0.0.1", 0)); var nat = new ReboundSocket(old, trace.receiveGate)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> {
                        if (event.getData() instanceof String line) {
                            if (line.equals("estimate"))
                                samples.add(new Estimate(stream.getParent()));
                            stream.sendData(line + "\n");
                        }
                    });
                }
            }, settings);
            KwikEndpoints.onConnection(listener, ready::complete);
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> nat).build();
            try {
                if (move == Move.NO_SPARE)
                    trace.noSpare = peer.getConnectionIdManager();
                if (move == Move.DISABLED)
                    KwikTransportPeer.configureClientTransportParameters(peer, version, tp -> tp.setDisableMigration(true));
                peer.connect();
                var channel = ready.get(4, TimeUnit.SECONDS);
                if (trace.offer != null)
                    assertTrue(trace.offer.awaitParameters().getDisableMigration());
                trace.sendAndAwaitAck(peer, new PingFrame());
                echo(peer, "estimate");
                var before = samples.remove();
                assertEquals(old.getLocalSocketAddress(), before.address);
                assertTrue(before.rtt < 333);
                trace.sendAndAwaitAck(peer, new PingFrame());
                var initialToken = trace.tokens.poll(3, TimeUnit.SECONDS);
                assertNotNull(initialToken);
                var challenge = new CompletableFuture<QuicPacket>();
                var released = new CompletableFuture<Void>();
                var probeSizes = new LinkedBlockingQueue<Integer>();
                trace.receiveGate.arm(peer, (packet, size) -> {
                    if (packet.getFrames().stream().noneMatch(PathChallengeFrame.class::isInstance))
                        return false;
                    probeSizes.add(size);
                    if (released.isDone())
                        return false;
                    challenge.complete(packet);
                    return true;
                });
                nat.rebind(next);
                assertTrue(old.isClosed());
                assertNotEquals(before.address.getPort(), next.getLocalPort());

                echo(peer, "estimate");
                var after = samples.remove();
                assertEquals(next.getLocalSocketAddress(), after.address);
                if (move == Move.IP) {
                    assertEquals(333, after.rtt);
                    assertEquals(12000, after.window);
                } else if (move == Move.DISABLED) {
                    assertTrue(after.rtt < 333);
                    assertTrue(after.window >= before.window);
                }
                var probe = challenge.get(3, TimeUnit.SECONDS);
                if (move == Move.NO_SPARE) {
                    assertEquals(1, peer.getConnectionIdManager().getAllConnectionIds().size());
                    assertArrayEquals(peer.getSourceConnectionId(), probe.getDestinationConnectionId());
                }
                trace.sendAndAwaitAck(peer, new PingFrame());
                assertNull(trace.tokens.poll());
                var first = probe.getFrames().stream().filter(PathChallengeFrame.class::isInstance).map(PathChallengeFrame.class::cast).findFirst().orElseThrow();
                released.complete(null);
                peer.send(new PathResponseFrame(Version.of(version), first.getData()), lost -> {
                }, true);
                var token = trace.tokens.poll(3, TimeUnit.SECONDS);
                assertNotNull(token);
                assertNotEquals(initialToken, token);
                if (move == Move.PORT) {
                    var firstSize = probeSizes.poll(3, TimeUnit.SECONDS);
                    assertNotNull(firstSize);
                    assertTrue(firstSize < 1200);
                    assertEquals(1200, probeSizes.poll(3, TimeUnit.SECONDS));
                }
                var reverse = new byte[8];
                new SecureRandom().nextBytes(reverse);
                peer.send(new PathChallengeFrame(Version.of(version), reverse), lost -> {
                }, true);
                trace.awaitReceived(f -> f instanceof PathResponseFrame response && Arrays.equals(reverse, response.getData()));
                echo(peer, "quic-peer");
                trace.sendAndAwaitAck(peer, new PingFrame());
                assertTrue(trace.tokens.isEmpty());
                if (move == Move.DISABLED) {
                    // isClose() can become true before the transport releases retired paths.
                    var closed = new CompletableFuture<Void>();
                    channel.onClose(ignored -> closed.complete(null));
                    peer.close();
                    closed.get(3, TimeUnit.SECONDS);
                    assertTrue(channel.isClose());
                    QuicPathTestSupport.assertRetiredPathsReleased(channel);
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void retiresCidsAfterNineRebindings(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var ports = new ArrayList<DatagramSocket>();
        var trace = new RebindingTrace(version);
        var ready = new CompletableFuture<QuicChannel>();
        try {
            // Reserve every port before switching so the OS cannot reuse a previous mapping.
            for (int i = 0; i <= 9; i++)
                ports.add(new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)));
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM));
            KwikEndpoints.onConnection(listener, ready::complete);
            try (var nat = new ReboundSocket(ports.get(0), trace.receiveGate)) {
                var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> nat).build();
                try {
                    peer.connect();
                    var channel = ready.get(3, TimeUnit.SECONDS);
                    assertNotNull(trace.tokens.poll(3, TimeUnit.SECONDS));
                    var ids = peer.getConnectionIdManager();
                    var used = new ArrayList<Integer>();
                    used.add(0);
                    for (int step = 1; step <= 9; step++) {
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                        while (!QuicPathTestSupport.hasUnusedPeerCid(channel) && System.nanoTime() < deadline)
                            Thread.sleep(5);
                        assertTrue(QuicPathTestSupport.hasUnusedPeerCid(channel), "missing spare CID before rebinding " + step);
                        trace.lastChallengeDestination = null;
                        var next = ports.get(step);
                        nat.rebind(next);
                        echo(peer, "m".repeat(1200));
                        assertNotNull(trace.tokens.poll(3, TimeUnit.SECONDS), "missing validation token at step " + step);
                        assertEquals(next.getLocalSocketAddress(), channel.getRemoteAddr());
                        byte[] destination = trace.lastChallengeDestination;
                        assertNotNull(destination, "missing challenge on rebinding " + step);
                        int sequence = ids.getAllConnectionIds().values().stream().filter(cid -> Arrays.equals(cid.getConnectionId(), destination)).findFirst().orElseThrow().getSequenceNumber();
                        assertFalse(used.contains(sequence), "reused challenge CID at step " + step);
                        used.add(sequence);
                        trace.sendAndAwaitAck(peer, new PingFrame());
                        var live = ids.getActiveConnectionIds();
                        for (int i = 0; i < used.size(); i++) {
                            var cid = ids.getAllConnectionIds().get(used.get(i)).getConnectionId();
                            assertEquals(i >= used.size() - 2, live.stream().anyMatch(value -> Arrays.equals(value, cid)), "CID " + used.get(i) + " after rebinding " + step);
                        }
                    }
                    assertTrue(trace.retired.containsAll(used.subList(0, 8)));
                    assertEquals(10, trace.distinct.size());
                } finally {
                    peer.close();
                }
            }
        } finally {
            ports.forEach(DatagramSocket::close);
            manager.shutdown();
        }
    }

    private static void echo(QuicClientConnectionImpl peer, String value) throws Exception {
        byte[] bytes = (value + "\n").getBytes(US_ASCII);
        var stream = peer.createStream(true);
        stream.getOutputStream().write(bytes);
        stream.getOutputStream().flush();
        assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
    }

    // Kwik retains its local address and CID choices as a NAT changes its external mapping.
    private static final class ReboundSocket extends DatagramSocket {
        private volatile DatagramSocket             external;
        private final    KwikApplicationReceiveGate receiveGate;

        ReboundSocket(DatagramSocket original, KwikApplicationReceiveGate receiveGate) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            external = original;
            this.receiveGate = receiveGate;
        }

        void rebind(DatagramSocket replacement) {
            var previous = external;
            external = replacement;
            previous.close();
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            external.send(packet);
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            int capacity = packet.getLength();
            while (true) {
                packet.setLength(capacity);
                var socket = external;
                try {
                    socket.receive(packet);
                    if (!this.receiveGate.shouldDiscard(packet)) {
                        return;
                    }
                } catch (SocketException closed) {
                    if (socket == external)
                        throw closed;
                }
            }
        }

        @Override
        public void close() {
            super.close();
            external.close();
        }
    }

    private static final class Estimate {
        final InetSocketAddress address;
        final long              rtt;
        final long              window;

        Estimate(QuicChannel channel) {
            address = (InetSocketAddress) channel.getRemoteAddr();
            rtt = channel.getQuicMonitor().getSmoothedRttMs();
            window = channel.getQuicMonitor().getCongestionWindow();
        }
    }

    private static final class RebindingTrace extends KwikApplicationPacketTrace {
        TransportParameterTrace offer;
        final KwikApplicationReceiveGate receiveGate;

        RebindingTrace(QuicVersion version) {
            this.receiveGate = new KwikApplicationReceiveGate(version, Role.Server);
        }

        @Override
        public void secret(String label, byte[] value) {
            this.receiveGate.secret(label, value);
        }

        final    Set<String>                 distinct = ConcurrentHashMap.newKeySet();
        final    LinkedBlockingQueue<String> tokens   = new LinkedBlockingQueue<>();
        volatile ConnectionIdManager         noSpare;
        volatile byte[]                      lastChallengeDestination;
        final    Set<Integer>                retired  = ConcurrentHashMap.newKeySet();

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            if (offer != null)
                offer.sent(time, packets);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            this.receiveGate.received(packet);
            super.received(time, datagram, packet);
            for (var frame : packet.getFrames()) {
                if (frame instanceof PathChallengeFrame)
                    lastChallengeDestination = packet.getDestinationConnectionId();
                if (frame instanceof RetireConnectionIdFrame retire)
                    retired.add(retire.getSequenceNr());
                if (frame instanceof HandshakeDoneFrame && noSpare != null)
                    noSpare.registerPeerCidLimit(1);
                if (frame instanceof NewTokenFrame token) {
                    String hex = HexFormat.of().formatHex(token.getToken());
                    if (distinct.add(hex))
                        tokens.add(hex);
                }
            }
        }
    }
}
