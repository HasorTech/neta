/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationDatagramReader;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdManager;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.send.SendOptions;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikProbePortInteropTest {
    enum Scenario {
        VALIDATE,
        DROP_FIRST,
        CLOSE,
        WAIT_CID,
        REPLACE,
        SHORT
    }

    @ParameterizedTest
    @CsvSource({ "V1,VALIDATE", "V2,VALIDATE", "V1,DROP_FIRST", "V2,DROP_FIRST", "V1,CLOSE", "V2,CLOSE", "V1,WAIT_CID", "V2,WAIT_CID", "V1,REPLACE", "V2,REPLACE", "V1,SHORT", "V2,SHORT" })
    void validatesProbePortBeforeSelectingIt(QuicVersion version, Scenario scenario) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var trace = new ProbeTrace(version);
        try (var old = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var candidate = new ObservedPort(); var replacement = scenario == Scenario.REPLACE ? new ObservedPort() : null) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM));
            KwikEndpoints.onConnection(listener, connected::complete);
            var opens = new AtomicInteger();
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> switch (opens.getAndIncrement()) {
                case 0 -> old;
                case 1 -> candidate;
                default -> replacement;
            }).build();
            try {
                var ids = peer.getConnectionIdManager();
                if (scenario == Scenario.WAIT_CID)
                    trace.limit = ids;
                peer.connect();
                var channel = connected.get(3, TimeUnit.SECONDS);
                trace.sendAndAwaitAck(peer, new PingFrame());
                byte[] first = probe(version, scenario, channel, peer, trace, old, candidate);
                if (scenario == Scenario.REPLACE) {
                    var used = ids.getPeerConnectionId(registeredAddress(candidate));
                    var sequence = ids.getAllPeerConnectionIds().values().stream().filter(cid -> Arrays.equals(cid.getConnectionId(), used)).findFirst().orElseThrow().getSequenceNumber();
                    ids.retireConnectionId(sequence);
                    trace.sendAndAwaitAck(peer, new PingFrame());
                    var second = probe(version, scenario, channel, peer, trace, old, replacement);
                    assertFalse(Arrays.equals(first, second));
                    var firstSequence = ids.getAllConnectionIds().values().stream().filter(cid -> Arrays.equals(cid.getConnectionId(), first)).findFirst().orElseThrow().getSequenceNumber();
                    trace.awaitReceived(f -> f instanceof RetireConnectionIdFrame retire && retire.getSequenceNr() == firstSequence);
                    echo(peer);
                    assertFalse(ids.getActiveConnectionIds().stream().anyMatch(cid -> Arrays.equals(cid, first)));
                    assertTrue(ids.getActiveConnectionIds().stream().anyMatch(cid -> Arrays.equals(cid, second)));
                    assertTrue(ids.getActiveConnectionIds().stream().anyMatch(cid -> Arrays.equals(cid, ids.getInitialConnectionId())));
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private byte[] probe(QuicVersion version, Scenario scenario, QuicChannel channel, QuicClientConnectionImpl peer, ProbeTrace trace, DatagramSocket old, ObservedPort candidate) throws Exception {
        var ids = peer.getConnectionIdManager();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!ids.unusedPeerConnectionIdAvailable() && System.nanoTime() < deadline)
            Thread.sleep(5);
        assertTrue(ids.unusedPeerConnectionIdAvailable());
        var candidateAcks = new LinkedBlockingQueue<AckFrame>();
        var responses = new LinkedBlockingQueue<Observation>();
        var challenges = new LinkedBlockingQueue<Observation>();
        candidate.reader = trace.inbound;
        candidate.cidLength = ids.getInitialConnectionId().length;
        candidate.filter = (packet, size) -> {
            if (ids.getActiveConnectionIds().stream().noneMatch(cid -> Arrays.equals(cid, packet.getDestinationConnectionId()))) {
                return false;
            }
            for (var frame : packet.getFrames()) {
                if (frame instanceof AckFrame ack)
                    candidateAcks.add(ack);
                if (frame instanceof PathResponseFrame response) {
                    responses.add(new Observation(response.getData(), packet.getDestinationConnectionId(), size));
                } else if (frame instanceof PathChallengeFrame challenge) {
                    challenges.add(new Observation(challenge.getData(), packet.getDestinationConnectionId(), size));
                }
            }
            // Keep Kwik from responding to PATH_CHALLENGE before the test releases it.
            return packet.getFrames().stream().anyMatch(f -> f instanceof PathChallengeFrame || f instanceof PathResponseFrame);
        };
        peer.addLocalAddress(null);
        var path = registeredAddress(candidate);
        var sender = KwikConnectionTestAccess.sender(peer);
        if (scenario == Scenario.SHORT) {
            sender.sendAlternateAddress(new PaddingOnlyProbe(Version.of(version)), path, SendOptions.noPadding());
            var first = challenges.poll(3, TimeUnit.SECONDS);
            assertNotNull(first);
            int credit = candidate.sentBytes.get();
            assertTrue(credit >= 65 && credit < 400);
            assertTrue(first.size < 1200);
            assertTrue(candidate.receivedBytes.get() <= 3 * credit);
            var second = challenges.poll(3, TimeUnit.SECONDS);
            assertNotNull(second);
            assertFalse(Arrays.equals(first.data, second.data));
            assertTrue(second.size < 1200);
            assertEquals(credit, candidate.sentBytes.get());
            assertTrue(candidate.receivedBytes.get() <= 3 * credit);
            sender.sendAlternateAddress(new PathResponseFrame(Version.of(version), second.data), path, SendOptions.getDefault());
            var expanded = challenges.poll(3, TimeUnit.SECONDS);
            assertNotNull(expanded);
            assertEquals(1200, expanded.size);
            assertEquals(credit + 1200, candidate.sentBytes.get());
            assertFalse(Arrays.equals(first.data, expanded.data));
            assertFalse(Arrays.equals(second.data, expanded.data));
            sender.sendAlternateAddress(new PathResponseFrame(Version.of(version), expanded.data), path, SendOptions.getDefault());
            assertNotNull(trace.response.poll(3, TimeUnit.SECONDS));
            assertNotNull(trace.response.poll(3, TimeUnit.SECONDS));
            trace.sendAndAwaitAck(peer, new PingFrame());
            echo(peer);
            assertEquals(old.getLocalSocketAddress(), channel.getRemoteAddr());
            return expanded.cid;
        }
        peer.sendPathChallenge(false, 0);
        var sent = trace.challenge.poll(3, TimeUnit.SECONDS);
        assertNotNull(sent);
        var token = sent.getFrames().stream().filter(PathChallengeFrame.class::isInstance).map(PathChallengeFrame.class::cast).findFirst().orElseThrow();
        assertEquals(1200, sent.getSize());
        assertFalse(Arrays.equals(ids.getInitialPeerConnectionId(), sent.getDestinationConnectionId()));
        if (scenario == Scenario.WAIT_CID) {
            trace.sendAndAwaitAck(peer, new PingFrame());
            assertEquals(1, ids.getAllConnectionIds().size());
            assertEquals(0, candidate.received.get());
            assertEquals(1, ids.sendNewConnectionId(0).getSequenceNumber());
            trace.sendAndAwaitAck(peer, new PingFrame());
        }
        var response = responses.poll(3, TimeUnit.SECONDS);
        assertNotNull(response);
        assertEquals(1200, response.size);
        assertArrayEquals(token.getData(), response.data);
        assertFalse(Arrays.equals(ids.getInitialConnectionId(), response.cid));
        if (scenario == Scenario.WAIT_CID)
            assertArrayEquals(ids.getAllConnectionIds().get(1).getConnectionId(), response.cid);
        var reverse = challenges.poll(3, TimeUnit.SECONDS);
        assertNotNull(reverse);
        assertEquals(1200, reverse.size);
        assertArrayEquals(response.cid, reverse.cid);
        if (scenario == Scenario.CLOSE) {
            var pending = QuicPathTestSupport.captureAlternateProbe(channel);
            assertTrue(pending.getAsBoolean());
            channel.closeWithApplicationError(123, "closing during validation").get(3, TimeUnit.SECONDS);
            assertFalse(pending.getAsBoolean());
            trace.awaitReceived(f -> f instanceof ConnectionCloseFrame close && close.getFrameType() == 0x1d && close.getErrorCode() == 123);
            return response.cid;
        }
        if (scenario == Scenario.DROP_FIRST) {
            var retry = challenges.poll(3, TimeUnit.SECONDS);
            assertNotNull(retry);
            assertFalse(Arrays.equals(reverse.data, retry.data));
            assertEquals(1200, retry.size);
            assertArrayEquals(response.cid, retry.cid);
            reverse = retry;
        }
        int before = candidate.received.get();
        trace.sendAndAwaitAck(peer, new PingFrame());
        assertEquals(before, candidate.received.get());
        assertEquals(old.getLocalSocketAddress(), channel.getRemoteAddr());
        sender.sendAlternateAddress(new PathResponseFrame(Version.of(version), reverse.data), path, SendOptions.getDefault());
        var sentResponse = trace.response.poll(3, TimeUnit.SECONDS);
        assertNotNull(sentResponse);
        assertEquals(1200, sentResponse.getSize());
        trace.sendAndAwaitAck(peer, new PingFrame());
        assertEquals(before, candidate.received.get());
        assertEquals(old.getLocalSocketAddress(), channel.getRemoteAddr());
        if (scenario == Scenario.REPLACE)
            return response.cid;
        peer.changeAddress(path.getPort());
        var activation = new PingFrame();
        trace.sendAndAwaitAck(peer, activation);
        long number = trace.sentPackets().stream().filter(p -> p.getFrames().contains(activation)).findFirst().orElseThrow().getPacketNumber();
        long ackDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        AckFrame ack;
        do {
            ack = candidateAcks.poll(ackDeadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            assertNotNull(ack, "the activation PING must be acknowledged on the candidate port");
        } while (ack.getAcknowledgedRanges().stream().noneMatch(range -> range.contains(number)));
        assertEquals(candidate.getLocalSocketAddress(), channel.getRemoteAddr());
        assertTrue(candidate.received.get() > before);
        echo(peer);
        assertTrue(challenges.isEmpty(), "validated path was probed again");
        return response.cid;
    }

    private static InetSocketAddress registeredAddress(DatagramSocket socket) {
        // Kwik indexes its socket factory entries by peer IP and local port.
        return new InetSocketAddress(socket.getInetAddress(), socket.getLocalPort());
    }

    private static void echo(QuicClientConnectionImpl peer) throws Exception {
        var stream = peer.createStream(true);
        byte[] bytes = "validated path\n".getBytes(US_ASCII);
        stream.getOutputStream().write(bytes);
        stream.getOutputStream().flush();
        assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
    }

    /**
     * Schedules the alternate address with Kwik's probe API, then supplies only PADDING
     * on the wire. A peer challenge or ACK would change the amplification scenario.
     */
    private static final class PaddingOnlyProbe extends PathChallengeFrame {
        private final Padding padding = new Padding(65);

        PaddingOnlyProbe(Version version) {
            super(version, new byte[8]);
        }

        @Override
        public int getFrameLength() {
            return this.padding.getFrameLength();
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            this.padding.serialize(buffer);
        }

        @Override
        public boolean isAckEliciting() {
            return false;
        }

        @Override
        public String toString() {
            return this.padding.toString();
        }
    }

    private static final class ObservedPort extends DatagramSocket {
        final AtomicInteger received = new AtomicInteger();

        final            AtomicInteger                    receivedBytes = new AtomicInteger();
        final            AtomicInteger                    sentBytes     = new AtomicInteger();
        private          KwikApplicationDatagramReader    reader;
        private          int                              cidLength;
        private volatile BiPredicate<QuicPacket, Integer> filter;

        ObservedPort() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            sentBytes.addAndGet(datagram.getLength());
            super.send(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                super.receive(datagram);
                int size = datagram.getLength();
                receivedBytes.addAndGet(size);
                received.incrementAndGet();
                var selectedFilter = this.filter;
                if (selectedFilter == null) {
                    return;
                }
                var packet = this.reader.read(datagram, this.cidLength);
                if (packet == null || !selectedFilter.test(packet, size)) {
                    return;
                }
                datagram.setLength(capacity);
            }
        }
    }

    private record Observation(byte[] data, byte[] cid, int size) {

        @Override
            public boolean equals(Object obj) {
                return obj instanceof Observation other && Objects.equals(this.data, other.data) && Objects.equals(this.cid, other.cid) && this.size == other.size;
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.data);
                hash = 31 * hash + Objects.hashCode(this.cid);
                hash = 31 * hash + Integer.hashCode(this.size);
                return hash;
            }

            @Override
            public String toString() {
                return "Observation[data=" + this.data + ", cid=" + this.cid + ", size=" + this.size + "]";
            }
        }

    private static final class ProbeTrace extends KwikApplicationPacketTrace {
        final    LinkedBlockingQueue<QuicPacket> challenge = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<QuicPacket> response  = new LinkedBlockingQueue<>();
        volatile ConnectionIdManager             limit;
        final    KwikApplicationDatagramReader   inbound;

        ProbeTrace(QuicVersion version) {
            this.inbound = new KwikApplicationDatagramReader(version, Role.Server);
        }

        @Override
        public void secret(String label, byte[] value) {
            this.inbound.secret(label, value);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            super.received(time, datagram, packet);
            this.inbound.received(packet);
            if (limit != null && packet.getFrames().stream().anyMatch(HandshakeDoneFrame.class::isInstance))
                limit.registerPeerCidLimit(1);
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            for (var packet : packets) {
                if (packet.getFrames().stream().anyMatch(frame -> frame instanceof PathChallengeFrame && !(frame instanceof PaddingOnlyProbe)))
                    challenge.add(packet);
                if (packet.getFrames().stream().anyMatch(PathResponseFrame.class::isInstance))
                    response.add(packet);
            }
        }
    }
}
