/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikPeer;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.path.KwikMigrationSocket;
import net.hasor.neta.channel.transport.quic.real.path.KwikPathValidationTrace;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.HandshakeDoneFrame;
import tech.kwik.core.frame.NewConnectionIdFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

@org.junit.jupiter.api.parallel.Isolated
class QuicKwikConfirmationPtoInteropTest {
    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void applicationProbeWaitsForHandshakeConfirmation(QuicVersion version) throws Exception {
        KwikPeer.withServerMigration(() -> verifyConfirmation(version));
    }

    private void verifyConfirmation(QuicVersion version) throws Exception {
        var manager = new NetManager();
        try (var socket = new KwikMigrationSocket(true)) {
            var trace = new ConfirmationTrace(socket);
            try (var server = KwikTransportPeer.open(socket, version, tp -> {
            }, trace)) {
                var accepted = new CompletableFuture<ServerConnectionImpl>();
                server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, peer) -> {
                    accepted.complete((ServerConnectionImpl) peer);
                    return new ApplicationProtocolConnection() {
                    };
                });
                server.start();
                var ready = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    if (ctx.getChannel() instanceof QuicChannel channel) {
                        assertTrue(QuicTlsTestSupport.handshakeKeysMatchConfirmation(channel, false));
                        var migrate = assertDoesNotThrow(channel::migrate);
                        assertTrue(migrate.isDone());
                        assertInstanceOf(SoCloseException.class, migrate.getCause());
                    }
                }, KwikEndpoints.config(version, false));
                trace.first.get(4, TimeUnit.SECONDS);
                var confirmation = trace.confirmation.get(3, TimeUnit.SECONDS);
                assertThrows(java.util.concurrent.TimeoutException.class, () -> trace.repeat.get(1600, TimeUnit.MILLISECONDS));
                trace.release(confirmation);
                var channel = (QuicChannel) ready.get(4, TimeUnit.SECONDS);
                assertTrue(QuicTlsTestSupport.handshakeKeysMatchConfirmation(channel, true));
                trace.repeat.get(3, TimeUnit.SECONDS);
                socket.setDeferred(false);
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                trace.deliverPeerCid();
                long cidDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!QuicPathTestSupport.hasUnusedPeerCid(channel) && System.nanoTime() < cidDeadline)
                    Thread.sleep(5);
                assertTrue(QuicPathTestSupport.hasUnusedPeerCid(channel), "Neta needs a spare destination CID to change ports");
                socket.coordinateMigration(accepted.get(3, TimeUnit.SECONDS), trace.validation);
                var original = channel.getLocalAddr();
                channel.migrate().get(4, TimeUnit.SECONDS);
                assertNotEquals(original, channel.getLocalAddr());
                var local = (java.net.InetSocketAddress) channel.getLocalAddr();
                trace.validation.await(local);
                channel.ping(2000).get(3, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class ConfirmationTrace extends NullLogger {
        private final KwikPathValidationTrace validation = new KwikPathValidationTrace();

        @Override
        public void info(String message) {
            validation.info(message);
        }

        final CompletableFuture<Void>           first        = new CompletableFuture<>();
        final CompletableFuture<DatagramPacket> confirmation = new CompletableFuture<>();
        final CompletableFuture<Void>           repeat       = new CompletableFuture<>();
        final KwikDeferredDatagramSocket        socket;
        long             number;
        byte[]           cid;
        List<QuicPacket> heldFlight;
        DatagramPacket   peerCid;

        ConfirmationTrace(KwikDeferredDatagramSocket socket) {
            this.socket = socket;
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (!(packet instanceof ShortHeaderPacket))
                return;
            for (var frame : packet.getFrames()) {
                if (frame instanceof NewConnectionIdFrame id && id.getSequenceNr() == 1) {
                    if (cid == null) {
                        cid = id.getConnectionId().clone();
                        number = packet.getPacketNumber();
                        first.complete(null);
                    } else if (packet.getPacketNumber() != number && Arrays.equals(cid, id.getConnectionId())) {
                        repeat.complete(null);
                    }
                }
            }
        }

        synchronized void release(DatagramPacket done) throws IOException {
            assertFalse(repeat.isDone());
            assertFalse(heldFlight.stream().filter(ShortHeaderPacket.class::isInstance).flatMap(p -> p.getFrames().stream()).anyMatch(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number))), "HANDSHAKE_DONE must leave the first NEW_CONNECTION_ID outstanding");
            socket.forward(done);
        }

        synchronized void deliverPeerCid() throws IOException {
            if (peerCid != null && peerCid != confirmation.getNow(null))
                socket.forward(peerCid);
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            if (datagram == null)
                return;
            boolean app = packets.stream().anyMatch(ShortHeaderPacket.class::isInstance);
            if (app && !repeat.isDone()) {
                if (peerCid == null && packets.stream().flatMap(p -> p.getFrames().stream()).anyMatch(NewConnectionIdFrame.class::isInstance))
                    peerCid = datagram;
                if (!confirmation.isDone() && packets.stream().flatMap(p -> p.getFrames().stream()).anyMatch(HandshakeDoneFrame.class::isInstance)) {
                    heldFlight = List.copyOf(packets);
                    confirmation.complete(datagram);
                }
                return;
            }
            try {
                socket.forward(datagram);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }
}
