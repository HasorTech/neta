/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.crypto.KwikCryptoTestAccess;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.generic.IntegerTooLargeException;
import tech.kwik.core.generic.InvalidIntegerEncodingException;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.*;
import tech.kwik.core.send.Sender;
import static org.junit.jupiter.api.Assertions.*;

/** Holds Kwik's TLS flight after the first two CRYPTO bytes until the peer authenticates their packet with an ACK. */
class KwikHandshakePrefix extends NullLogger {
    private static final int                           PREFIX_BYTES         = 2;
    private final        Version                       version;
    private final        EncryptionLevel               level;
    private final        boolean                       sendUnexpectedToken;
    private final        List<byte[]>                  pending              = new ArrayList<>();
    private final        List<QuicPacket>              earlyPackets         = new ArrayList<>();
    private final        List<Integer>                 initialDatagramSizes = new ArrayList<>();
    private final        CompletableFuture<QuicPacket> acknowledged         = new CompletableFuture<>();
    private final        CompletableFuture<Void>       suffixSent           = new CompletableFuture<>();
    private              byte[]                        sourceId;
    private              long                          prefixNumber         = -1;
    private              long                          tokenBearingPacket   = -1;
    private              boolean                       tokenBearingPacketAcknowledged;
    private              int                           retries;
    private              int                           ackDelayMillis;
    private              boolean                       prefixQueued;
    private              CryptoStream                  original;
    private              Sender                        sender;

    KwikHandshakePrefix(Version version, EncryptionLevel level) {
        this(version, level, false);
    }

    KwikHandshakePrefix(Version version, EncryptionLevel level, boolean sendUnexpectedToken) {
        this.version = version;
        this.level = level;
        this.sendUnexpectedToken = sendUnexpectedToken;
    }

    void install(QuicConnectionImpl peer, Role role) {
        original = KwikConnectionTestAccess.cryptoStream(peer, level);
        sender = KwikConnectionTestAccess.sender(peer);
        if (sendUnexpectedToken) {
            assertEquals(Role.Server, role);
            assertEquals(EncryptionLevel.Initial, level);
            sender.setInitialToken(new byte[] { 'T' });
        }
        KwikConnectionTestAccess.replaceCryptoStream(peer, level, new PrefixStream(role));
    }

    DatagramSocket socket() throws IOException {
        return new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
            @Override
            public void receive(DatagramPacket datagram) throws IOException {
                super.receive(datagram);
                recordInitialDatagram(datagram);
            }
        };
    }

    final class DelayedServerInitialSocket extends DatagramSocket {
        private final CompletableFuture<Void> initialReleased = new CompletableFuture<>();
        private       boolean                 held;
        private       boolean                 earlyHandshake;

        DelayedServerInitialSocket() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public synchronized void send(DatagramPacket datagram) throws IOException {
            var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
            if (!held && header.remaining() >= 7 && InitialPacket.isInitial(Byte.toUnsignedInt(header.get()), header.getInt())) {
                held = true;
                int start = datagram.getOffset();
                byte[] original = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                var originalDatagram = new DatagramPacket(original, original.length, datagram.getSocketAddress());
                int handshake = initialEnd(header);
                if (handshake < header.limit()) {
                    send(new DatagramPacket(datagram.getData(), handshake, header.limit() - handshake, datagram.getSocketAddress()));
                }
                CompletableFuture.delayedExecutor(120, TimeUnit.MILLISECONDS).execute(() -> release(originalDatagram));
                return;
            }
            if (!initialReleased.isDone() && header.remaining() >= 5) {
                byte flags = header.get(datagram.getOffset());
                if (LongHeaderPacket.isLongHeaderPacket(flags, version) && LongHeaderPacket.determineType(flags, version) == HandshakePacket.class) {
                    earlyHandshake = true;
                }
            }
            super.send(datagram);
        }

        private synchronized void release(DatagramPacket original) {
            try {
                super.send(original);
                initialReleased.complete(null);
            } catch (IOException e) {
                initialReleased.completeExceptionally(e);
            }
        }

        void verifyDelay() throws Exception {
            initialReleased.get(2, TimeUnit.SECONDS);
            synchronized (this) {
                assertTrue(earlyHandshake, "protected Handshake bytes must precede ServerHello on UDP");
            }
            assertTrue(ackDelayMillis >= 80, "Handshake ACK delay reported by Neta: " + ackDelayMillis + " ms");
        }

        private int initialEnd(ByteBuffer header) throws IOException {
            try {
                int destination = Byte.toUnsignedInt(header.get());
                header.position(header.position() + destination);
                int source = Byte.toUnsignedInt(header.get());
                header.position(header.position() + source);
                int token = VariableLengthInteger.parseInt(header);
                header.position(header.position() + token);
                int payload = VariableLengthInteger.parseInt(header);
                return header.position() + payload;
            } catch (InvalidIntegerEncodingException | IntegerTooLargeException | IllegalArgumentException | java.nio.BufferUnderflowException e) {
                throw new IOException("Cannot determine the end of the Kwik Initial packet", e);
            }
        }
    }

    private synchronized void recordInitialDatagram(DatagramPacket datagram) {
        if (level != EncryptionLevel.Initial || !prefixQueued || acknowledged.isDone() || datagram.getLength() < 7) {
            return;
        }
        var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
        if (InitialPacket.isInitial(Byte.toUnsignedInt(header.get()), header.getInt())) {
            initialDatagramSizes.add(datagram.getLength());
        }
    }

    @Override
    public synchronized void sent(Instant time, QuicPacket packet) {
        if (packet instanceof RetryPacket) {
            retries++;
        }
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        for (var packet : packets) {
            if (packet.getEncryptionLevel() != level) {
                continue;
            }
            for (var frame : packet.getFrames()) {
                if (frame instanceof CryptoFrame crypto) {
                    if (crypto.getOffset() == 0 && prefixNumber < 0) {
                        assertEquals(PREFIX_BYTES, crypto.getLength());
                        if (sendUnexpectedToken && packet instanceof InitialPacket initial && initial.getToken() != null && initial.getToken().length > 0) {
                            assertEquals(-1, tokenBearingPacket, "only the first Initial should carry a token");
                            assertArrayEquals(new byte[] { 'T' }, initial.getToken());
                            tokenBearingPacket = initial.getPacketNumber();
                            sender.setInitialToken(new byte[0]);
                            continue;
                        }
                        prefixNumber = packet.getPacketNumber();
                        sourceId = ((LongHeaderPacket) packet).getSourceConnectionId();
                        earlyPackets.forEach(this::releaseOnAck);
                        earlyPackets.clear();
                    } else if (crypto.getOffset() == PREFIX_BYTES) {
                        assertTrue(acknowledged.isDone(), "CRYPTO suffix was sent before the prefix was acknowledged");
                        suffixSent.complete(null);
                    }
                }
            }
        }
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        if (packet.getEncryptionLevel() != level || !prefixQueued) {
            return;
        }
        if (acknowledged.isDone()) {
            inspectUnexpectedAcknowledgment(packet);
        } else if (prefixNumber < 0) {
            earlyPackets.add(packet);
        } else {
            releaseOnAck(packet);
        }
    }

    private void inspectUnexpectedAcknowledgment(QuicPacket packet) {
        if (tokenBearingPacket >= 0) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof AckFrame ack && ack.getAckedPacketNumbers().anyMatch(number -> number == tokenBearingPacket)) {
                    tokenBearingPacketAcknowledged = true;
                }
            }
        }
    }

    private void releaseOnAck(QuicPacket packet) {
        inspectUnexpectedAcknowledgment(packet);
        if (acknowledged.isDone()) {
            return;
        }
        for (var frame : packet.getFrames()) {
            if (frame instanceof AckFrame ack && ack.getAckedPacketNumbers().anyMatch(number -> number == prefixNumber)) {
                ackDelayMillis = ack.getAckDelay();
                acknowledged.complete(packet);
                pending.forEach(this::writeBytes);
                pending.clear();
                sender.flush();
                return;
            }
        }
    }

    void verify(boolean netaServer) throws Exception {
        QuicPacket ack = acknowledged.get(2, TimeUnit.SECONDS);
        suffixSent.get(2, TimeUnit.SECONDS);
        if (level == EncryptionLevel.Initial) {
            assertArrayEquals(sourceId, ack.getDestinationConnectionId());
            assertEquals(netaServer, ack.getSize() < 1200);
            assertTrue(initialDatagramSizes.contains(ack.getSize()), "Initial ACK must be observed as its own UDP datagram");
        }
    }

    synchronized void verifyServerInitialToken(boolean retry) {
        assertTrue(tokenBearingPacket >= 0, "Kwik sent a protected Initial with a nonempty token");
        assertTrue(prefixNumber > tokenBearingPacket, "Kwik retransmitted the prefix in a new tokenless Initial");
        assertFalse(tokenBearingPacketAcknowledged, "Neta must not ACK a server Initial with a token");
        assertEquals(retry ? 1 : 0, retries, "Kwik Retry packets sent");
    }

    private void writeBytes(byte[] bytes) {
        KwikCryptoTestAccess.write(original, bytes);
    }

    private final class PrefixStream extends CryptoStream {
        PrefixStream(Role role) {
            super(VersionHolder.with(version), level, role, KwikHandshakePrefix.this);
        }

        @Override
        public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
            original.add(frame);
        }

        @Override
        public String toStringReceived() {
            return original.toStringReceived();
        }

        @Override
        public String toStringSent() {
            return original.toStringSent();
        }

        @Override
        public void write(HandshakeMessage message, boolean flush) {
            synchronized (KwikHandshakePrefix.this) {
                if (acknowledged.isDone()) {
                    original.write(message, flush);
                    return;
                }
                byte[] bytes = message.getBytes();
                if (!prefixQueued) {
                    prefixQueued = true;
                    pending.add(Arrays.copyOfRange(bytes, PREFIX_BYTES, bytes.length));
                    writeBytes(Arrays.copyOf(bytes, PREFIX_BYTES));
                    if (flush) {
                        sender.flush();
                    }
                } else {
                    pending.add(bytes);
                }
            }
        }
    }
}
