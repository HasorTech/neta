/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPacketNumberTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikSparseAckInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true", "V1,false", "V2,true", "V2,false" })
    void sparseApplicationPacketsKeepAckRangesBounded(QuicVersion version, boolean server) throws Exception {
        try (var socket = new KwikDeferredDatagramSocket(false)) {
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
            }, config -> {
            }, ctx -> {
            }, socket, new Trace(socket), (channel, peer, trace) -> {
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                trace.buildingRanges = true;
                socket.setDeferred(true);
                var skipped = new ArrayList<Long>();
                PingFrame ping = null;
                for (int i = 0; i < 80; i++) {
                    skipped.add(trace.skipPaddingPacket(peer));
                    ping = trace.sendSparsePing(peer);
                }
                var previous = trace.ackFor(trace.packetOf(ping).getPacketNumber());
                assertEquals(64, trace.maxRanges, "Maximum ACK ranges across the sparse sequence");
                for (long number : skipped) {
                    assertNull(trace.ackFor(number), "acknowledged UDP packet dropped by the fixture: " + number);
                }
                trace.buildingRanges = false;
                var confirm = ackAndPing(previous.getPacketNumber());
                trace.sendAndAwaitAck(peer, confirm);
                var after = trace.ackFor(trace.packetOf(confirm).getPacketNumber());
                var ack = trace.ackIn(after);
                assertTrue(ack.getAckedPacketNumbers().min(Long::compare).orElseThrow() >= trace.ackIn(previous).getLargestAcknowledged());
                assertTrue(ack.getLargestAcknowledged() > trace.ackIn(previous).getLargestAcknowledged());

                var padding = new Padding(4);
                trace.only = padding;
                Thread.sleep(100);
                peer.send(padding, lost -> {
                }, true);
                trace.awaitSent(f -> f == padding);
                var paddingPacket = trace.packetOf(padding);
                assertTrue(paddingPacket.getFrames().stream().allMatch(Padding.class::isInstance));
                long paddingNumber = paddingPacket.getPacketNumber();
                Thread.sleep(100);
                assertNull(trace.ackFor(paddingNumber));
                trace.only = null;
                trace.sendAndAwaitAck(peer, new PingFrame());
                assertNotNull(trace.ackFor(paddingNumber));

                channel.ping(2000).get(3, TimeUnit.SECONDS);
                var duplicate = ackAndPing(previous.getPacketNumber());
                trace.only = duplicate;
                QuicPacketNumberTestSupport.simulateApplicationPtoBackoff(channel, 2);
                assertTrue(QuicPacketNumberTestSupport.hasApplicationPtoBackoff(channel));
                trace.sendAndAwaitAck(peer, duplicate);
                assertTrue(QuicPacketNumberTestSupport.hasApplicationPtoBackoff(channel));
                trace.only = null;
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                assertFalse(QuicPacketNumberTestSupport.hasApplicationPtoBackoff(channel));
            });
        }
    }

    private static PingFrame ackAndPing(long carrier) {
        var ack = new AckFrame(carrier);
        return new PingFrame() {
            public int getFrameLength() {
                return ack.getFrameLength() + super.getFrameLength();
            }

            public void serialize(ByteBuffer buffer) {
                ack.serialize(buffer);
                super.serialize(buffer);
            }
        };
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        final         KwikDeferredDatagramSocket socket;
        final         List<QuicPacket>           acknowledgments = new ArrayList<>();
        volatile      boolean                    buildingRanges;
        private final java.util.Set<Long>        withheld        = new java.util.HashSet<>();
        volatile      Padding                    omitted;
        volatile      QuicFrame                  only;
        volatile      int                        maxRanges;

        Trace(KwikDeferredDatagramSocket socket) {
            this.socket = socket;
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            var frames = packets.stream().flatMap(p -> p.getFrames().stream()).toList();
            try {
                var skip = omitted;
                boolean discard = skip != null && frames.contains(skip) && frames.stream().allMatch(Padding.class::isInstance);
                // An ordinary ACK can confirm Neta's ACK carrier and prune its ranges
                // before the test sends its explicit ACK-of-ACK.
                discard |= buildingRanges && frames.stream().anyMatch(AckFrame.class::isInstance);
                if (discard) {
                    packets.stream().filter(ShortHeaderPacket.class::isInstance).forEach(packet -> withheld.add(packet.getPacketNumber()));
                } else if (only == null || frames.contains(only)) {
                    socket.forward(datagram);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            super.sent(time, packets);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(AckFrame.class::isInstance)) {
                acknowledgments.add(packet);
                maxRanges = Math.max(maxRanges, ackIn(packet).getAcknowledgedRanges().size());
            }
            super.received(time, datagram, packet);
        }

        AckFrame ackIn(QuicPacket p) {
            return p.getFrames().stream().filter(AckFrame.class::isInstance).map(AckFrame.class::cast).findFirst().orElseThrow();
        }

        synchronized QuicPacket ackFor(long number) {
            return acknowledgments.stream().filter(p -> ackIn(p).getAcknowledgedRanges().stream().anyMatch(r -> r.contains(number))).findFirst().orElse(null);
        }

        synchronized PingFrame sendSparsePing(QuicConnectionImpl peer) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            do {
                var ping = new PingFrame();
                peer.send(ping, lost -> {
                }, true);
                awaitSent(frame -> frame == ping);
                long number = packetOf(ping).getPacketNumber();
                if (!withheld.contains(number)) {
                    awaitReceived(frame -> frame instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number)));
                    return ping;
                }
            } while (System.nanoTime() < deadline);
            throw new AssertionError("Kwik did not send an unconfirmed sparse PING");
        }

        synchronized long skipPaddingPacket(QuicConnectionImpl peer) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            try {
                do {
                    var padding = new Padding(4);
                    this.omitted = padding;
                    peer.send(padding, lost -> {
                    }, true);
                    awaitSent(frame -> frame == padding);
                    var packet = packetOf(padding);
                    if (withheld.contains(packet.getPacketNumber()) && packet.getFrames().stream().allMatch(Padding.class::isInstance)) {
                        return packet.getPacketNumber();
                    }
                    // Mixed packets do not count toward the 80 padding-only gaps.
                } while (System.nanoTime() < deadline);
                throw new AssertionError("Kwik did not assemble a padding-only packet");
            } finally {
                this.omitted = null;
            }
        }

        synchronized QuicPacket packetOf(QuicFrame frame) {
            return sentPackets().stream().filter(p -> p.getFrames().contains(frame)).findFirst().orElseThrow();
        }
    }
}
