/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.crypto;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikTransportCloseTrace;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.send.Sender;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

/** Lets Kwik protect and recover a deliberately fragmented TLS flight on real UDP. */
public class KwikHandshakeFragments extends NullLogger implements AutoCloseable {
    private static final int     FIRST_FRAGMENT_BYTES  = 3;
    private static final int     CRYPTO_FRAME_OVERHEAD = 10;
    private static final long    OVER_LIMIT_OFFSET     = 512L * 1024;
    private final        Version version;

    public enum Flight {
        IN_ORDER(false, false, false),
        REORDERED(true, false, false),
        OVERLAPPING(true, true, false),
        RECOVERED(true, true, true);

        final boolean reorder;
        final boolean overlap;
        final boolean loss;

        Flight(boolean reorder, boolean overlap, boolean loss) {
            this.reorder = reorder;
            this.overlap = overlap;
            this.loss = loss;
        }
    }

    private final    Flight                                  flight;
    private final    EncryptionLevel                         probeLevel;
    private final    boolean                                 injectMaxData;
    private final    CompletableFuture<Void>                 maxDataSent      = new CompletableFuture<>();
    private final    CompletableFuture<ConnectionCloseFrame> transportClose   = new CompletableFuture<>();
    private final    CompletableFuture<Long>                 overflowOffset   = new CompletableFuture<>();
    private final    KwikDeferredDatagramSocket              socket;
    private volatile long                                    firstInitial     = -1;
    private volatile long                                    laterInitial     = -1;
    private volatile long                                    droppedHandshake = -1;
    private final    Set<Long>                               retransmissions  = new HashSet<>();
    private          boolean                                 recoveryAcknowledged;
    private          boolean                                 lossAcknowledged;
    private          boolean                                 serverFlight;
    private volatile boolean                                 observedFirstFragment;
    private volatile boolean                                 observedFollowingFragment;
    private volatile boolean                                 observedOverlap;
    private          WireFragment                            discardedFragment;
    private          DatagramPacket                          heldInitial;

    public KwikHandshakeFragments(Version version, Flight flight) throws IOException {
        this(version, flight, null, false, new KwikDeferredDatagramSocket(true));
    }

    KwikHandshakeFragments(Version version, EncryptionLevel probeLevel) throws IOException {
        this(version, Flight.IN_ORDER, probeLevel, false, new KwikDeferredDatagramSocket(true));
    }

    public KwikHandshakeFragments(Version version, KwikDeferredDatagramSocket socket) {
        this(version, Flight.IN_ORDER, null, false, socket);
    }

    static KwikHandshakeFragments withMaxData(Version version, EncryptionLevel level) throws IOException {
        return new KwikHandshakeFragments(version, Flight.IN_ORDER, level, true, new KwikDeferredDatagramSocket(true));
    }

    private KwikHandshakeFragments(Version version, Flight flight, EncryptionLevel probeLevel, boolean injectMaxData, KwikDeferredDatagramSocket socket) {
        this.version = version;
        this.flight = flight;
        this.injectMaxData = injectMaxData;
        this.probeLevel = probeLevel;
        this.socket = socket;
    }

    public DatagramSocket socket() {
        return socket;
    }

    public void install(QuicConnectionImpl peer) {
        serverFlight = peer instanceof ServerConnectionImpl;
        for (var level : List.of(EncryptionLevel.Initial, EncryptionLevel.Handshake)) {
            var original = KwikConnectionTestAccess.cryptoStream(peer, level);
            var stream = new FragmentingStream(original, level, KwikConnectionTestAccess.sender(peer));
            KwikConnectionTestAccess.replaceCryptoStream(peer, level, stream);
        }
    }

    private final class FragmentingStream extends CryptoStream {
        private final CryptoStream           inbound;
        private final EncryptionLevel        level;
        private final Sender                 sender;
        private final ArrayDeque<ByteBuffer> unsent = new ArrayDeque<>();
        private       int                    streamOffset;

        FragmentingStream(CryptoStream inbound, EncryptionLevel level, Sender sender) {
            super(VersionHolder.with(version), level, serverFlight ? Role.Server : Role.Client, KwikHandshakeFragments.this);
            this.inbound = inbound;
            this.level = level;
            this.sender = sender;
        }

        @Override
        public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
            this.inbound.add(frame);
        }

        @Override
        public synchronized void write(HandshakeMessage message, boolean flush) {
            this.unsent.addLast(ByteBuffer.wrap(message.getBytes()));
            scheduleFrame();
            if (flush) {
                this.sender.flush();
            }
        }

        @Override
        public synchronized void reset() {
            this.inbound.reset();
            this.unsent.clear();
            this.streamOffset = 0;
        }

        private void scheduleFrame() {
            this.sender.send(this::nextFrame, CRYPTO_FRAME_OVERHEAD, this.level, this::retry);
        }

        private synchronized QuicFrame nextFrame(int available) {
            if (this.unsent.isEmpty() || available <= CRYPTO_FRAME_OVERHEAD) {
                return null;
            }
            boolean first = this.streamOffset == 0;
            int limit = Math.min(available - CRYPTO_FRAME_OVERHEAD, first ? FIRST_FRAGMENT_BYTES : 127);
            ByteBuffer payload = ByteBuffer.allocate(limit);
            while (payload.hasRemaining() && !this.unsent.isEmpty()) {
                var message = this.unsent.getFirst();
                int length = Math.min(payload.remaining(), message.remaining());
                payload.put(message.slice().limit(length));
                message.position(message.position() + length);
                if (!message.hasRemaining()) {
                    this.unsent.removeFirst();
                }
            }
            int start = this.streamOffset;
            this.streamOffset += payload.position();
            if (!this.unsent.isEmpty()) {
                scheduleFrame();
            }
            if (first && this.level == probeLevel && injectMaxData) {
                return new MaxDataFrame(1);
            }
            // Keep the reordered ServerHello out of the Handshake datagram selected for loss.
            boolean padding = flight.reorder && this.level == EncryptionLevel.Initial && (first || serverFlight && flight.loss);
            var frame = new CryptoFrame(version, start, Arrays.copyOf(payload.array(), payload.position()));
            return new WireFragment(frame, available, padding, this.level == probeLevel && !injectMaxData);
        }

        private void retry(QuicFrame frame) {
            this.sender.send(frame, this.level, this::retry);
        }
    }

    @Override
    public void sent(Instant time, QuicPacket packet) {
        sent(time, List.of(packet));
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        DatagramPacket datagram = socket.take();
        try {
            boolean prefix = false;
            boolean following = false;
            boolean drop = false;
            boolean overlap = false;
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (packet.getEncryptionLevel() == probeLevel && frame instanceof MaxDataFrame) {
                        assertNotNull(datagram);
                        maxDataSent.complete(null);
                    }
                    if (packet.getEncryptionLevel() == probeLevel && frame instanceof CryptoFrame crypto && crypto.getOffset() >= OVER_LIMIT_OFFSET) {
                        assertNotNull(datagram, "Kwik must emit the over-limit fragment in a real UDP datagram");
                        overflowOffset.complete(crypto.getOffset());
                    }
                    if (!(frame instanceof WireFragment fragment)) {
                        continue;
                    }
                    if (fragment.getOffset() == 0 && fragment.getLength() == FIRST_FRAGMENT_BYTES) {
                        observedFirstFragment = true;
                        if (packet.getEncryptionLevel() == EncryptionLevel.Initial && firstInitial < 0) {
                            prefix = true;
                            firstInitial = packet.getPacketNumber();
                        }
                    }
                    if (fragment.getOffset() == FIRST_FRAGMENT_BYTES) {
                        observedFollowingFragment = true;
                        if (packet.getEncryptionLevel() == EncryptionLevel.Initial && heldInitial != null) {
                            following = true;
                            laterInitial = packet.getPacketNumber();
                        }
                    }
                    assertNotNull(datagram, "Kwik must emit this fragment in a real UDP datagram");
                    overlap |= fragment.overlaps.size() == 2;
                    if (flight.loss && packet.getEncryptionLevel() == EncryptionLevel.Handshake && fragment.getOffset() <= FIRST_FRAGMENT_BYTES && FIRST_FRAGMENT_BYTES < fragment.getUpToOffset()) {
                        if (droppedHandshake < 0) {
                            droppedHandshake = packet.getPacketNumber();
                            discardedFragment = fragment;
                            drop = true;
                        } else if (packet.getPacketNumber() > droppedHandshake && fragment.getOffset() == discardedFragment.getOffset() && Arrays.equals(fragment.getStreamData(), discardedFragment.getStreamData())) {
                            retransmissions.add(packet.getPacketNumber());
                        }
                    }
                }
            }
            if (drop) {
                if (serverFlight)
                    assertTrue(packets.stream().allMatch(p -> p.getEncryptionLevel() == EncryptionLevel.Handshake), "loss injection must only discard the selected Handshake flight");
                return;
            }
            observedOverlap |= overlap;
            if (flight.reorder && prefix) {
                heldInitial = datagram;
            } else {
                socket.forward(datagram, packets);
                if (flight.reorder && following) {
                    socket.forward(heldInitial);
                    heldInitial = null;
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot forward Kwik test datagram", e);
        }
    }

    private final KwikTransportCloseTrace closeWire = new KwikTransportCloseTrace();
    private       Long                    closeTrigger;

    @Override
    public void decrypted(String label, byte[] payload) {
        closeWire.decrypted(label, payload);
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        Long trigger = closeWire.takeTrigger();
        for (var frame : packet.getFrames()) {
            if (flight.loss && packet.getEncryptionLevel() == EncryptionLevel.Handshake && frame instanceof AckFrame ack) {
                if (droppedHandshake >= 0)
                    lossAcknowledged |= ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(droppedHandshake));
                for (long pn : retransmissions) {
                    if (ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(pn)))
                        recoveryAcknowledged = true;
                }
            }
            if (frame instanceof ConnectionCloseFrame close && close.hasTransportError() && !transportClose.isDone()) {
                closeTrigger = trigger;
                transportClose.complete(close);
            }
        }
    }

    void sendPostHandshakeOverflow(QuicConnectionImpl peer) {
        peer.send(new CryptoFrame(version, OVER_LIMIT_OFFSET, new byte[] { 'x' }), packetLost -> {
        }, true);
    }

    void verifyOverflow() throws Exception {
        assertEquals(OVER_LIMIT_OFFSET, overflowOffset.get(2, TimeUnit.SECONDS));
        verifyTransportClose(0x0d, 0x06);
    }

    void verifyMaxDataRejected() throws Exception {
        maxDataSent.get(2, TimeUnit.SECONDS);
        verifyTransportClose(0x0a, 0x10);
    }

    public void verifyTransportClose(int code, int frameType) throws Exception {
        var close = transportClose.get(3, TimeUnit.SECONDS);
        assertEquals(code, close.getErrorCode());
        assertEquals(Long.valueOf(frameType), closeTrigger);
    }

    public synchronized void verify() {
        assertTrue(observedFirstFragment, "expected an encoded CRYPTO prefix of three bytes");
        assertTrue(observedFollowingFragment, "expected a fragment at CRYPTO offset three");
        if (flight.reorder) {
            assertTrue(firstInitial >= 0 && laterInitial > firstInitial);
            assertNull(heldInitial, "later Initial must be sent before the held prefix");
        }
        if (flight.overlap) {
            assertTrue(observedOverlap, "expected two nested overlapping CRYPTO fragments");
        }
        if (flight.loss) {
            assertTrue(droppedHandshake >= 0 && !retransmissions.isEmpty(), "expected a different Handshake packet to recover the discarded CRYPTO bytes");
            assertFalse(lossAcknowledged, "Neta acknowledged the discarded packet");
            if (serverFlight)
                assertTrue(recoveryAcknowledged, "Kwik must receive a Neta Handshake ACK covering the recovered server CRYPTO");
        }
    }

    @Override
    public void close() {
        socket.close();
    }

    private final class WireFragment extends CryptoFrame {
        private final List<CryptoFrame> overlaps;
        private final int               frameLength;

        WireFragment(CryptoFrame original, int available, boolean fillPacket, boolean overflow) {
            super(version, original.getOffset() + (overflow ? OVER_LIMIT_OFFSET : 0), original.getStreamData());
            byte[] bytes = original.getStreamData();
            if (flight.overlap && bytes.length >= 8 && super.getFrameLength() + 32 <= available) {
                overlaps = List.of(new CryptoFrame(version, getOffset() + 2, Arrays.copyOfRange(bytes, 2, 8)), new CryptoFrame(version, getOffset() + 2, Arrays.copyOfRange(bytes, 2, 5)));
            } else {
                overlaps = List.of();
            }
            frameLength = fillPacket ? available : super.getFrameLength() + overlaps.stream().mapToInt(CryptoFrame::getFrameLength).sum();
        }

        @Override
        public int getFrameLength() {
            return frameLength;
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            int start = buffer.position();
            for (var duplicated : overlaps) {
                duplicated.serialize(buffer);
            }
            super.serialize(buffer);
            while (buffer.position() - start < frameLength) {
                buffer.put((byte) 0);
            }
        }
    }
}
