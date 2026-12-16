/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicLimitedListenerTestManager;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.impl.VersionHolder;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.HandshakePacket;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikPendingListenerInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void pendingInitialReceivesRepeatedExpiryClose(QuicVersion version, boolean pto) throws Exception {
        var manager = new NetManager();
        var established = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setTpMaxIdleTimeout(0);
        settings.setConnectTimeoutMs(800);
        var trace = new InitialCloseTrace();
        try (var gate = new InitialCloseGate(version, pto)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, established::add);
            var pending = KwikEndpoints.client(listener.getListenPort(), version).initialRtt(pto ? 650 : 3000).socketFactory(destination -> gate).logger(trace).build();
            try {
                var first = CompletableFuture.runAsync(() -> assertThrows(ConnectException.class, pending::connect));
                gate.flight.get(3, TimeUnit.SECONDS);
                var sibling = KwikEndpoints.client(listener.getListenPort(), version).build();
                try {
                    sibling.connect();
                    var live = established.poll(3, TimeUnit.SECONDS);
                    assertNotNull(live);
                    live.ping(3000).get(4, TimeUnit.SECONDS);

                    byte[] original = gate.droppedClose.get(3, TimeUnit.SECONDS);
                    assertTrue(original.length < 1200);
                    assertEquals(1, gate.initialsAtDrop, "Kwik had not yet sent its PTO when the close was lost");
                    if (!pto)
                        gate.sendCoalescedTrigger(version, original, listener.getListenPort());
                    byte[] repeated = gate.repeatedClose.get(4, TimeUnit.SECONDS);
                    assertArrayEquals(original, Arrays.copyOf(repeated, original.length));
                    if (pto)
                        assertTrue(gate.sentInitials.get() >= 2);
                    else
                        assertEquals(1, gate.sentInitials.get());
                    assertFalse(trace.receivedHandshake.get());
                    assertEquals(2, trace.closeCode.get(3, TimeUnit.SECONDS));
                    first.get(6, TimeUnit.SECONDS);
                    live.ping(3000).get(4, TimeUnit.SECONDS);
                    assertTrue(established.isEmpty());
                } finally {
                    sibling.close();
                }
            } finally {
                pending.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,promote", "V2,promote", "V1,concurrent", "V2,concurrent", "V1,expire", "V2,expire", "V1,default-expire", "V2,default-expire" })
    void pendingSlotsFollowListenerOwnership(QuicVersion version, String mode) throws Exception {
        boolean expires = mode.endsWith("expire");
        boolean defaultListener = mode.equals("default-expire");
        boolean admitsSibling = defaultListener || mode.equals("concurrent");
        var manager = defaultListener ? new NetManager() : new QuicLimitedListenerTestManager(admitsSibling ? 2 : 1);
        var established = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setTpMaxIdleTimeout(0);
        settings.setConnectTimeoutMs(expires ? 800 : 0);
        var trace = new InitialCloseTrace();
        try (var firstGate = new FlightGate(true, expires); var secondGate = new FlightGate(false, false)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, established::add);
            int port = listener.getListenPort();
            var first = KwikEndpoints.client(port, version).initialRtt(650).maxOpenPeerInitiatedUnidirectionalStreams(1).socketFactory(destination -> firstGate).logger(trace).build();
            var second = KwikEndpoints.client(port, version).initialRtt(180).maxOpenPeerInitiatedUnidirectionalStreams(1).socketFactory(destination -> secondGate).build();
            try {
                var firstDone = connect(first, expires);
                firstGate.arrived.get(3, TimeUnit.SECONDS);
                var secondDone = connect(second, false);
                if (admitsSibling) {
                    secondDone.get(3, TimeUnit.SECONDS);
                    verifyEstablished(established, second);
                } else {
                    secondGate.sentInitial.get(3, TimeUnit.SECONDS);
                    assertThrows(java.util.concurrent.TimeoutException.class, () -> secondGate.arrived.get(150, TimeUnit.MILLISECONDS));
                    assertTrue(established.isEmpty());
                }

                if (expires) {
                    assertEquals(2, trace.closeCode.get(3, TimeUnit.SECONDS));
                    assertFalse(trace.receivedHandshake.get());
                } else {
                    firstGate.release = true;
                    firstDone.get(4, TimeUnit.SECONDS);
                    verifyEstablished(established, first);
                }
                if (!admitsSibling) {
                    secondDone.get(5, TimeUnit.SECONDS);
                    verifyEstablished(established, second);
                }
                firstDone.get(5, TimeUnit.SECONDS);
                assertTrue(established.isEmpty());
            } finally {
                second.close();
                first.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(QuicVersion.class)
    void peerInitialCloseReleasesSlotAndLateInitialGetsNoReply(QuicVersion version) throws Exception {
        var manager = new QuicLimitedListenerTestManager(1);
        var established = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setTpMaxIdleTimeout(0);
        settings.setConnectTimeoutMs(0);
        try (var gate = new FlightGate(true, false)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, established::add);
            int port = listener.getListenPort();
            var first = KwikEndpoints.client(port, version).connectTimeout(Duration.ofSeconds(3)).initialRtt(650).socketFactory(destination -> gate).build();
            try {
                var firstDone = connect(first, true);
                gate.arrived.get(3, TimeUnit.SECONDS);
                gate.sendInitialClose(version);
                var sibling = KwikEndpoints.client(port, version).build();
                try {
                    sibling.connect();
                    var live = established.poll(3, TimeUnit.SECONDS);
                    assertNotNull(live);
                    live.ping(3000).get(4, TimeUnit.SECONDS);
                    int beforeReplay = gate.received.get();
                    gate.replayInitial();
                    Thread.sleep(150);
                    assertEquals(beforeReplay, gate.received.get(), "the draining server must ignore the delayed Initial");
                    live.ping(3000).get(4, TimeUnit.SECONDS);
                    firstDone.get(4, TimeUnit.SECONDS);
                    assertTrue(established.isEmpty());
                } finally {
                    sibling.close();
                }
            } finally {
                first.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static CompletableFuture<Void> connect(QuicClientConnection peer, boolean expires) {
        return CompletableFuture.runAsync(() -> {
            if (expires)
                assertThrows(ConnectException.class, peer::connect);
            else
                assertDoesNotThrow(() -> {
                    peer.connect();
                });
        });
    }

    private static void verifyEstablished(LinkedBlockingQueue<QuicChannel> established, QuicClientConnection peer) throws Exception {
        var channel = established.poll(3, TimeUnit.SECONDS);
        assertNotNull(channel);
        // A reliable stream verifies which peer owns the slot even if the first packet is lost.
        var incoming = new CompletableFuture<QuicStream>();
        peer.setPeerInitiatedStreamCallback(incoming::complete);
        long id = channel.allocateUniStreamId();
        channel.sendData(QuicMessage.of(id, ByteBuf.wrap(new byte[] { 42 }), true)).get(3, TimeUnit.SECONDS);
        var stream = incoming.get(3, TimeUnit.SECONDS);
        assertEquals(id, stream.getStreamId());
        assertEquals(42, stream.getInputStream().read());
    }

    private static final class FlightGate extends DatagramSocket {
        final         CompletableFuture<DatagramPacket> sentInitial = new CompletableFuture<>();
        final         AtomicInteger                     received    = new AtomicInteger();
        final         CompletableFuture<Void>           arrived     = new CompletableFuture<>();
        volatile      boolean                           release;
        volatile      boolean                           suppressSends;
        private final boolean                           passExpiryClose;
        private final ArrayDeque<DatagramPacket>        held        = new ArrayDeque<>();

        FlightGate(boolean hold, boolean passExpiryClose) throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.release = !hold;
            this.passExpiryClose = passExpiryClose;
            setSoTimeout(20);
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            if (suppressSends)
                return;
            super.send(datagram);
            if (!sentInitial.isDone()) {
                int start = datagram.getOffset();
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                sentInitial.complete(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
            }
        }

        void sendInitialClose(QuicVersion version) throws Exception {
            suppressSends = true;
            var initial = sentInitial.join();
            var header = ByteBuffer.wrap(initial.getData());
            header.position(5);
            var destination = new byte[Byte.toUnsignedInt(header.get())];
            header.get(destination);
            var source = new byte[Byte.toUnsignedInt(header.get())];
            header.get(source);
            var wireVersion = Version.of(version);
            var secrets = new ConnectionSecrets(new VersionHolder(wireVersion), Role.Client, null, new NullLogger());
            secrets.computeInitialKeys(destination);
            var close = new InitialPacket(wireVersion, source, destination, null, new ConnectionCloseFrame(wireVersion, 0, true));
            close.setPacketNumber(16);
            close.ensureSize(1200);
            byte[] bytes = close.generatePacketBytes(secrets.getOwnAead(EncryptionLevel.Initial));
            super.send(new DatagramPacket(bytes, bytes.length, initial.getSocketAddress()));
        }

        void replayInitial() throws IOException {
            super.send(sentInitial.join());
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            for (; ; ) {
                if (release && !held.isEmpty()) {
                    var queued = held.remove();
                    System.arraycopy(queued.getData(), 0, datagram.getData(), datagram.getOffset(), queued.getLength());
                    datagram.setLength(queued.getLength());
                    datagram.setSocketAddress(queued.getSocketAddress());
                    return;
                }
                datagram.setLength(capacity);
                try {
                    super.receive(datagram);
                } catch (SocketTimeoutException retry) {
                    // Recheck the release flag even if no further datagrams arrive.
                    continue;
                }
                received.incrementAndGet();
                arrived.complete(null);
                if (release)
                    return;
                if (passExpiryClose) {
                    // The server's expiry close is an unpadded Initial, unlike its handshake flight.
                    if (datagram.getLength() < 1200 && (datagram.getData()[datagram.getOffset()] & 0x80) != 0)
                        return;
                } else {
                    int start = datagram.getOffset();
                    byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                    held.add(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
                }
            }
        }
    }

    private static final class InitialCloseTrace extends NullLogger {
        final AtomicBoolean           receivedHandshake = new AtomicBoolean();
        final CompletableFuture<Long> closeCode         = new CompletableFuture<>();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof HandshakePacket)
                receivedHandshake.set(true);
            if (!(packet instanceof InitialPacket))
                return;
            for (var frame : packet.getFrames()) {
                if (frame instanceof ConnectionCloseFrame close && close.hasTransportError())
                    closeCode.complete(close.getErrorCode());
            }
        }
    }

    private static final class InitialCloseGate extends DatagramSocket {
        final         CompletableFuture<Void>   flight        = new CompletableFuture<>();
        final         CompletableFuture<byte[]> droppedClose  = new CompletableFuture<>();
        final         CompletableFuture<byte[]> repeatedClose = new CompletableFuture<>();
        private final int                       initialType;
        private final boolean                   allowPto;
        final         AtomicInteger             sentInitials  = new AtomicInteger();
        volatile      int                       initialsAtDrop;

        InitialCloseGate(QuicVersion version, boolean allowPto) throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.initialType = version == QuicVersion.V2 ? 0xd0 : 0xc0;
            this.allowPto = allowPto;
        }

        void sendCoalescedTrigger(QuicVersion version, byte[] close, int port) throws IOException {
            var header = ByteBuffer.wrap(close);
            header.position(5);
            int destinationLength = Byte.toUnsignedInt(header.get());
            header.position(header.position() + destinationLength);
            byte[] serverCid = new byte[Byte.toUnsignedInt(header.get())];
            header.get(serverCid);

            // A wrong-version Handshake precedes a short packet addressed to the closing server CID.
            var other = version == QuicVersion.V1 ? Version.QUIC_version_2 : Version.QUIC_version_1;
            byte flags = (byte) (version == QuicVersion.V1 ? 0xf0 : 0xe0);
            var payload = ByteBuffer.allocate(42 + 2 * serverCid.length + 400);
            payload.put(flags).putInt(other.getId()).put((byte) serverCid.length).put(serverCid);
            payload.put((byte) 0).put((byte) 32).put(new byte[32]);
            payload.put((byte) 0x40).put(serverCid).put(new byte[400]);
            super.send(new DatagramPacket(payload.array(), payload.position(), new InetSocketAddress("127.0.0.1", port)));
        }

        @Override
        public void send(DatagramPacket datagram) throws IOException {
            if ((datagram.getData()[datagram.getOffset()] & 0xf0) == this.initialType) {
                // Control which wire event can trigger the second close.
                if (this.sentInitials.get() > 0 && (!this.allowPto || !this.droppedClose.isDone())) {
                    return;
                }
                this.sentInitials.incrementAndGet();
            }
            super.send(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            for (; ; ) {
                datagram.setLength(capacity);
                super.receive(datagram);
                int start = datagram.getOffset();
                int length = datagram.getLength();
                if ((datagram.getData()[start] & 0xf0) != initialType)
                    continue;
                if (length >= 1200) {
                    flight.complete(null);
                    continue;
                }
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + length);
                if (!droppedClose.isDone()) {
                    initialsAtDrop = sentInitials.get();
                    droppedClose.complete(bytes);
                    continue;
                }
                byte[] original = droppedClose.join();
                if (bytes.length >= original.length && Arrays.equals(original, 0, original.length, bytes, 0, original.length)) {
                    repeatedClose.complete(bytes);
                    datagram.setLength(original.length);
                    return;
                }
            }
        }
    }
}
