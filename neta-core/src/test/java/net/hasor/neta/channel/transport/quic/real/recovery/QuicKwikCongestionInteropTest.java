/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.net.DatagramPacket;
import java.net.SocketException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPacketNumberTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikCongestionInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1", "true,V2", "false,V1", "false,V2" })
    void congestionWindowGrowsOnlyWithSufficientOfferedLoad(boolean netaServer, QuicVersion version) throws Exception {
        var opened = new CompletableFuture<QuicStreamChannel>();
        var echoed = new CompletableFuture<String>();
        ProtoInitializer application = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if ("open".equals(event.getData()))
                        opened.complete(stream);
                    else if (event.getData() instanceof String text)
                        echoed.complete(text);
                });
            }
        };
        var firstFlight = new CompletableFuture<Void>();
        try (var socket = new KwikFeedbackSocket()) {
            var trace = new KwikApplicationPacketTrace() {
                @Override
                public synchronized void received(Instant time, int datagram, QuicPacket packet) {
                    super.received(time, datagram, packet);
                    if (socket.isHoldingFeedback() && packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(frame -> frame instanceof StreamFrame data && data.getOffset() + data.getLength() >= 10_000)) {
                        firstFlight.complete(null);
                    }
                }
            };
            KwikStreamExchange.run(netaServer, version, QuicChannelMode.STREAM, tp -> tp.setMaxAckDelay(200), config -> {
            }, application, socket, trace, (channel, peer, observation) -> {
                var incoming = new CompletableFuture<QuicStream>();
                peer.setPeerInitiatedStreamCallback(incoming::complete);
                QuicStreamChannel stream;
                if (netaServer) {
                    var request = peer.createStream(true);
                    request.getOutputStream().write("open\n".getBytes(US_ASCII));
                    request.getOutputStream().flush();
                    incoming.complete(request);
                    stream = opened.get(3, TimeUnit.SECONDS);
                } else {
                    stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                }
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                var monitor = channel.getQuicMonitor();
                assertEquals(12_000, monitor.getCongestionWindow());
                for (int i = 0; i < 4; i++)
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                assertEquals(12_000, monitor.getCongestionWindow());

                String bulk = "q".repeat(65_536);
                byte[] expected = (bulk + "\n").getBytes(US_ASCII);
                socket.measureLargeDatagrams();
                socket.holdFeedback(true);
                var write = stream.sendData(bulk + "\n");
                try {
                    firstFlight.get(3, TimeUnit.SECONDS);
                    assertTrue(monitor.getBytesInFlight() >= 10_000);
                } finally {
                    socket.release();
                }
                write.get(5, TimeUnit.SECONDS);
                var remote = incoming.get(3, TimeUnit.SECONDS);
                byte[] bytes = remote.getInputStream().readNBytes(expected.length);
                assertArrayEquals(expected, bytes);
                remote.getOutputStream().write(bytes);
                remote.getOutputStream().flush();
                assertEquals(bulk, echoed.get(5, TimeUnit.SECONDS));
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                assertTrue(monitor.getCongestionWindow() > 12_000);
                var datagramSizes = socket.largeDatagramSizes();
                assertTrue(datagramSizes.getCount() > 0);
                assertTrue(datagramSizes.getMax() <= 1200);
            });
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "true,V2", "false,V1", "false,V2" })
    void fullWindowOfSmallPingsAccumulatesAdditiveIncrease(boolean netaServer, QuicVersion version) throws Exception {
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        try (var socket = new TransitSocket(gate)) {
            var receivedPings = new LinkedBlockingQueue<Long>();
            var wirePings = new ConcurrentLinkedQueue<Long>();
            KwikStreamExchange.run(netaServer, version, QuicChannelMode.STREAM, tp -> tp.setMaxAckDelay(200), config -> {
            }, ctx -> {
            }, socket, receiveTrace(gate, packet -> {
                if (socket.isHoldingFeedback() && isPing(packet)) {
                    receivedPings.add(packet.getPacketNumber());
                }
            }), (channel, peer, trace) -> {
                var loseNext = new AtomicBoolean();
                var dropped = new LinkedBlockingQueue<Long>();
                gate.arm(peer, (packet, size) -> {
                    if (isPing(packet)) {
                        if (loseNext.compareAndSet(true, false)) {
                            dropped.add(packet.getPacketNumber());
                            return true;
                        }
                        if (socket.isHoldingFeedback()) {
                            wirePings.add(packet.getPacketNumber());
                        }
                    }
                    return false;
                });
                socket.delayMillis = 25;
                for (int i = 0; i < 5; i++)
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                loseOnePing(channel, loseNext, dropped);
                var monitor = channel.getQuicMonitor();
                assertEquals(6000, monitor.getCongestionWindow());
                socket.delayMillis = 0;
                var pending = new ArrayList<Future<Long>>();
                List<Long> parsedPings = new ArrayList<>();
                socket.holdFeedback(true);
                try {
                    for (int i = 0; i < 300; i++) {
                        var ping = channel.ping(3000);
                        if (ping.isDone()) {
                            assertThrows(ExecutionException.class, () -> ping.get(1, TimeUnit.SECONDS));
                            break;
                        }
                        pending.add(ping);
                        // Wait for parsing before sending the next small packet. ACKs still stay
                        // on the peer until the entire congestion window is in flight.
                        Long parsedNumber = receivedPings.poll(2, TimeUnit.SECONDS);
                        assertNotNull(parsedNumber, () -> "Kwik parsed " + parsedPings + ", socket saw " + wirePings);
                        parsedPings.add(parsedNumber);
                    }
                    assertTrue(pending.size() > 100 && pending.size() < 300);
                    long flight = monitor.getBytesInFlight();
                    assertTrue(flight > 5950 && flight <= 6000, "flight=" + flight);
                    long lastPing = parsedPings.get(parsedPings.size() - 1);
                    trace.awaitSent(frame -> frame instanceof AckFrame ack && acknowledges(ack, lastPing));
                    assertTrue(ackFrames(trace, parsedPings.get(0)).size() > 1, "feedback must include separate ACKs");
                } finally {
                    socket.release();
                }
                for (var ping : pending)
                    ping.get(4, TimeUnit.SECONDS);
                long growth = monitor.getCongestionWindow() - 6000;
                assertTrue(growth >= 1080 && growth <= 1200, () -> "growth=" + growth + ", UDP PINGs=" + wirePings + ", parsed PINGs=" + parsedPings + ", Kwik ACKs=" + ackFrames(trace, parsedPings.get(0)));
                socket.delayMillis = 25;
                for (int i = 0; i < 2; i++) {
                    long half = monitor.getCongestionWindow() / 2;
                    loseOnePing(channel, loseNext, dropped);
                    assertEquals(Math.max(2400, half), monitor.getCongestionWindow());
                    assertEquals(half, monitor.getSsthresh());
                }
            });
        }
    }

    private static void loseOnePing(QuicChannel channel, AtomicBoolean loseNext, LinkedBlockingQueue<Long> dropped) throws Exception {
        loseNext.set(true);
        channel.ping(3000);
        assertNotNull(dropped.poll(2, TimeUnit.SECONDS));
        for (int i = 0; i < 4; i++)
            channel.ping(3000).get(4, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "true,V2", "false,V1", "false,V2" })
    void persistentLossOfProtectedPingsReducesWindow(boolean netaServer, QuicVersion version) throws Exception {
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        try (var socket = new TransitSocket(gate)) {
            KwikStreamExchange.run(netaServer, version, QuicChannelMode.STREAM, tp -> {
            }, config -> {
            }, ctx -> {
            }, socket, receiveTrace(gate), (channel, peer, trace) -> {
                var dropping = new AtomicBoolean();
                var first = new AtomicLong();
                var prolonged = new CompletableFuture<Long>();
                var requiredLossMillis = new AtomicLong();
                gate.arm(peer, (packet, size) -> {
                    if (!(packet instanceof ShortHeaderPacket) || !dropping.get())
                        return false;
                    if (isPing(packet)) {
                        long now = System.nanoTime();
                        first.compareAndSet(0, now);
                        long span = TimeUnit.NANOSECONDS.toMillis(now - first.get());
                        if (span >= requiredLossMillis.get()) {
                            prolonged.complete(span);
                        }
                    }
                    return true;
                });
                for (int i = 0; i < 5; i++)
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                var monitor = channel.getQuicMonitor();
                assertTrue(monitor.getMinRttMs() < 40);
                assertTrue(monitor.getCongestionWindow() > 2400);
                long basePto = QuicPacketNumberTestSupport.applicationProbeTimeout(channel);
                // The first surviving probe has an extra 50 ms RTT, which can grow the PTO.
                long required = Math.max(650, 4 * basePto + 300);
                requiredLossMillis.set(required);
                dropping.set(true);
                long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(required + 2500);
                while (!prolonged.isDone() && System.nanoTime() < end) {
                    channel.ping(3000);
                    Thread.sleep(75);
                }
                assertTrue(prolonged.isDone(), "loss window should cover " + required + " ms at base PTO " + basePto);
                socket.delayMillis = 50;
                dropping.set(false);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                assertEquals(2400, monitor.getCongestionWindow(), "loss span " + prolonged.join() + " ms, base PTO " + basePto);
                long resetMinimum = monitor.getMinRttMs();
                assertTrue(resetMinimum >= 40, "minimum=" + resetMinimum);
                socket.delayMillis = 0;
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                assertTrue(monitor.getMinRttMs() < resetMinimum);
            });
        }
    }

    private static KwikApplicationPacketTrace receiveTrace(KwikApplicationReceiveGate gate) {
        return receiveTrace(gate, packet -> {
        });
    }

    private static KwikApplicationPacketTrace receiveTrace(KwikApplicationReceiveGate gate, Consumer<QuicPacket> receive) {
        return new KwikApplicationPacketTrace() {
            @Override
            public void secret(String label, byte[] value) {
                gate.secret(label, value);
            }

            @Override
            public synchronized void received(Instant time, int datagram, QuicPacket packet) {
                gate.received(packet);
                super.received(time, datagram, packet);
                receive.accept(packet);
            }
        };
    }

    private static boolean acknowledges(AckFrame ack, long packetNumber) {
        return ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(packetNumber));
    }

    private static List<AckFrame> ackFrames(KwikApplicationPacketTrace trace, long firstPing) {
        return trace.sentPackets().stream().flatMap(packet -> packet.getFrames().stream()).filter(AckFrame.class::isInstance).map(AckFrame.class::cast).filter(ack -> acknowledges(ack, firstPing)).toList();
    }

    private static boolean isPing(QuicPacket packet) {
        return packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(PingFrame.class::isInstance);
    }

    private static final class TransitSocket extends KwikFeedbackSocket {
        volatile int delayMillis;

        TransitSocket(KwikApplicationReceiveGate gate) throws SocketException {
            super(320, gate); // The full-window test submits at most 300 PINGs.
        }

        @Override
        protected void beforeDelivery(DatagramPacket packet) {
            if (delayMillis > 0 && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(delayMillis));
            }
        }
    }
}
