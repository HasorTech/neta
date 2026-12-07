/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import tech.kwik.agent15.engine.TlsClientEngine;
import tech.kwik.agent15.engine.TlsServerEngine;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.*;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.HandshakePacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

public final class KwikFinishedProbe extends NullLogger {
    private static final long EARLY        = 0;
    private static final long SIMULTANEOUS = 1;

    private final KwikDeferredDatagramSocket socket       = new KwikDeferredDatagramSocket(true);
    private final Version                    version;
    private final Role                       role;
    private final Flight                     outgoing     = new Flight();
    private final Flight                     incoming     = new Flight();
    private final ArrayDeque<DatagramPacket> held         = new ArrayDeque<>();
    private final CompletableFuture<Void>    acknowledged = new CompletableFuture<>();
    private       QuicConnectionImpl         engineOwner;
    private       boolean                    sentPair;
    private       boolean                    earlyAck;

    public KwikFinishedProbe(Version version, Role role) throws IOException {
        this.version = version;
        this.role = role;
    }

    public DatagramSocket socket() {
        return this.socket;
    }

    public void install(QuicConnectionImpl peer) {
        // The server factory calls install before the TLS engine is assigned.
        engineOwner = peer;
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        var datagram = socket.take();
        if (datagram == null)
            return;
        try {
            var wire = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength()).slice();
            var stock = ByteBuffer.allocate(wire.remaining());
            var retained = new ArrayList<QuicPacket>();
            var sender = KwikConnectionTestAccess.sender(engineOwner);
            boolean requeued = false;
            for (var packet : packets) {
                int size = packet.getSize();
                if (packet instanceof ShortHeaderPacket && packet.getPacketNumber() <= SIMULTANEOUS) {
                    // The probes own these wire numbers. Requeue the frames through Kwik so
                    // the first genuine application datagram uses its next packet number.
                    for (var frame : packet.getFrames()) {
                        if (!(frame instanceof Padding)) {
                            sender.send(frame, EncryptionLevel.App);
                            requeued = true;
                        }
                    }
                } else {
                    retained.add(packet);
                    stock.put(wire.slice(wire.position(), size));
                }
                wire.position(wire.position() + size);
            }
            if (requeued) {
                sender.flush();
            }
            if (retained.isEmpty()) {
                return;
            }
            packets = retained;
            datagram = new DatagramPacket(stock.array(), stock.position(), datagram.getSocketAddress());
            if (sentPair && !acknowledged.isDone() && packets.stream().flatMap(p -> p.getFrames().stream()).anyMatch(HandshakeDoneFrame.class::isInstance)) {
                held.add(datagram);
                return;
            }
            int end = 0;
            for (var packet : packets) {
                end += packet.getSize();
                if (!(packet instanceof HandshakePacket) || sentPair || !outgoing.finished(packet))
                    continue;
                var tls = KwikConnectionTestAccess.tlsEngine(engineOwner);
                var cipher = tls instanceof TlsClientEngine client ? client.getSelectedCipher() : ((TlsServerEngine) tls).getSelectedCipher();
                var probeKeys = new ConnectionSecrets(VersionHolder.with(version), role, null, this);
                probeKeys.computeHandshakeSecrets(tls, cipher);
                probeKeys.computeApplicationSecrets(tls);
                var key = probeKeys.getOwnAead(EncryptionLevel.App);
                var ping = new ShortHeaderPacket(version, packet.getDestinationConnectionId(), new PingFrame());
                ping.setPacketNumber(EARLY);
                forward(ping.generatePacketBytes(key), datagram);
                ping.setPacketNumber(SIMULTANEOUS);
                byte[] last = ping.generatePacketBytes(key);
                assertTrue(end + last.length <= 1200, "Finished and PING must fit in one datagram");
                byte[] pair = ByteBuffer.allocate(end + last.length).put(datagram.getData(), 0, end).put(last).array();
                forward(pair, datagram);
                if (end < datagram.getLength())
                    forward(Arrays.copyOfRange(datagram.getData(), end, datagram.getLength()), datagram);
                sentPair = true;
                return;
            }
            socket.forward(datagram);
        } catch (Exception | AssertionError failure) {
            acknowledged.completeExceptionally(failure);
            throw new AssertionError(failure);
        }
    }

    private void forward(byte[] bytes, DatagramPacket datagram) throws IOException {
        socket.forward(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        if (packet instanceof HandshakePacket)
            incoming.finished(packet);
        if (!(packet instanceof ShortHeaderPacket))
            return;
        for (var frame : packet.getFrames()) {
            if (!(frame instanceof AckFrame ack))
                continue;
            earlyAck |= ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(EARLY));
            if (sentPair && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(SIMULTANEOUS))) {
                try {
                    while (!held.isEmpty())
                        socket.forward(held.remove());
                    acknowledged.complete(null);
                } catch (IOException e) {
                    acknowledged.completeExceptionally(e);
                }
            }
        }
    }

    public void verify() throws Exception {
        acknowledged.get(4, TimeUnit.SECONDS);
        synchronized (this) {
            assertTrue(incoming.complete);
            assertFalse(earlyAck);
        }
    }

    private static final class Flight {
        final ByteBuffer bytes    = ByteBuffer.allocate(16384);
        final BitSet     received = new BitSet();
        int     offset;
        boolean complete;

        boolean finished(QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (!(frame instanceof CryptoFrame crypto))
                    continue;
                int at = Math.toIntExact(crypto.getOffset());
                byte[] fragment = crypto.getStreamData();
                bytes.put(at, fragment);
                received.set(at, at + fragment.length);
            }
            int available = received.nextClearBit(0);
            while (!complete && offset + 4 <= available) {
                int header = bytes.getInt(offset);
                int length = header & 0xffffff;
                if (offset + 4 + length > available)
                    break;
                offset += 4 + length;
                if ((header >>> 24) == 20) {
                    assertEquals(32, length);
                    complete = true;
                }
            }
            return complete;
        }
    }
}
