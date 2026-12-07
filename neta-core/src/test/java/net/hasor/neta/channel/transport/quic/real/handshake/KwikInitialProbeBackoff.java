/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Keeps server CRYPTO queued while Kwik acknowledges client Initials normally. */
final class KwikInitialProbeBackoff extends NullLogger {
    private final Version           version;
    private final int               releaseAt;
    private final List<Runnable>    pending               = new ArrayList<>();
    private final Set<Long>         probes                = new HashSet<>();
    private final Set<Long>         acknowledged          = new HashSet<>();
    private       boolean           released;
    private       boolean           onlyInitialAcks       = true;
    private       boolean           everyProbeFollowedAck = true;
    private       int               smallestInitial       = Integer.MAX_VALUE;
    private       long              previous;
    private       long              interval;
    private       long              largest               = -1;
    private       ConnectionSecrets secrets;

    KwikInitialProbeBackoff(Version version, int releaseAt) {
        this.version = version;
        this.releaseAt = releaseAt;
    }

    DatagramSocket socket() throws IOException {
        return new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
            @Override
            public void receive(DatagramPacket datagram) throws IOException {
                super.receive(datagram);
                try {
                    inspect(datagram);
                } catch (Exception e) {
                    throw new IOException("Cannot inspect the Kwik client Initial", e);
                }
            }
        };
    }

    private synchronized void inspect(DatagramPacket datagram) throws Exception {
        var wire = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength()).slice();
        if (wire.remaining() < 5 || !InitialPacket.isInitial(wire.get(0) & 0xff, wire.getInt(1)))
            return;
        smallestInitial = Math.min(smallestInitial, wire.remaining());
        if (released)
            return;
        if (secrets == null) {
            wire.position(5);
            var destination = new byte[wire.get() & 0xff];
            wire.get(destination);
            secrets = new ConnectionSecrets(new VersionHolder(version), Role.Server, null, this);
            secrets.computeInitialKeys(destination);
            wire.rewind();
        }
        var packet = new InitialPacket(version);
        var copy = ByteBuffer.allocate(wire.remaining()).put(wire).flip();
        packet.parse(copy, secrets.getPeerAead(EncryptionLevel.Initial), largest, this, 0);
        largest = Math.max(largest, packet.getPacketNumber());
        if (packet.getFrames().stream().noneMatch(f -> f instanceof CryptoFrame || f instanceof PingFrame))
            return;
        if (!probes.add(packet.getPacketNumber()))
            return;
        everyProbeFollowedAck &= acknowledged.size() == probes.size() - 1;
        long now = System.nanoTime();
        interval = now - previous;
        previous = now;
        if (probes.size() == releaseAt) {
            released = true;
            pending.forEach(Runnable::run);
            pending.clear();
        } else if (releaseAt == 5) {
            Thread.sleep(40);
        }
    }

    void install(QuicConnectionImpl peer) {
        for (var level : List.of(EncryptionLevel.Initial, EncryptionLevel.Handshake)) {
            var original = KwikConnectionTestAccess.cryptoStream(peer, level);
            KwikConnectionTestAccess.replaceCryptoStream(peer, level, new CryptoStream(VersionHolder.with(this.version), level, Role.Server, this) {
                @Override
                public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
                    original.add(frame);
                }

                @Override
                public void write(HandshakeMessage message, boolean flush) {
                    synchronized (KwikInitialProbeBackoff.this) {
                        if (!released) {
                            pending.add(() -> original.write(message, true));
                            return;
                        }
                        original.write(message, flush);
                    }
                }

                @Override
                public void reset() {
                    original.reset();
                }
            });
        }
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        if (released)
            return;
        for (var packet : packets) {
            onlyInitialAcks &= packet instanceof InitialPacket;
            for (var frame : packet.getFrames()) {
                if (frame instanceof AckFrame ack) {
                    probes.stream().filter(n -> KwikHandshakeAckProbe.acknowledges(ack, n)).forEach(acknowledged::add);
                } else {
                    onlyInitialAcks &= frame instanceof Padding;
                }
            }
        }
    }

    synchronized void verify() {
        assertTrue(smallestInitial >= 1200);
        assertTrue(onlyInitialAcks);
        assertTrue(everyProbeFollowedAck);
        assertEquals(releaseAt, probes.size());
        assertEquals(releaseAt - 1, acknowledged.size());
        if (releaseAt == 5)
            assertTrue(TimeUnit.NANOSECONDS.toMillis(interval) >= 250, "fifth interval ns " + interval);
    }
}
