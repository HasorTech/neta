/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.DatagramFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.packet.ZeroRttPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QuicKwikSingleUseTicketInteropTest {
    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void concurrentOffersCanConsumeTheTicketOnce(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var pool = Executors.newFixedThreadPool(2);
        var delivered = new CopyOnWriteArrayList<String>();
        try {
            var settings = KwikEndpoints.config(version, true).setTicketPolicy(QuicTicketPolicy.REJECT).setStreamMode(QuicChannelMode.STREAM).setTpInitialDatagramFrameMaxData(1200);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), application(delivered), settings);
            int port = listener.getListenPort();
            var initial = KwikEndpoints.client(port, version).enableDatagramExtension().build();
            QuicSessionTicket original;
            try {
                initial.connect();
                assertFalse(initial.getServerCertificateChain().isEmpty());
                echo(initial, "initial");
                original = KwikTicketExchange.awaitTicket(initial);
                assertFalse(original.getTlsSessionTicket().hasEarlyDataExtension());
            } finally {
                initial.close();
            }
            var ready = new CountDownLatch(2);
            var first = pool.submit(() -> offer(port, version, original, "first", ready, 1));
            var second = pool.submit(() -> offer(port, version, original, "second", ready, 1));
            assertNotEquals(first.get(8, TimeUnit.SECONDS), second.get(8, TimeUnit.SECONDS));
            assertFalse(offer(port, version, original, "after-race", new CountDownLatch(1), 1));
            assertEquals(List.of("ordinary-after-race", "ordinary-first", "ordinary-second"), delivered.stream().sorted().toList());
        } finally {
            pool.shutdownNow();
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,constant", "V2,constant", "V1,accept", "V2,accept", "V1,reject", "V2,reject", "V1,snapshot", "V2,snapshot" })
    void earlyDataUsesListenerDecision(QuicVersion version, String mode) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        var pipeline = application(new CopyOnWriteArrayList<>());
        var decisions = new AtomicInteger();
        boolean accept = !mode.equals("reject");
        if (!mode.equals("constant")) {
            boolean save = "snapshot".equals(mode);
            settings.setTicketPolicy(new QuicTicketPolicy() {
                @Override
                public QuicTicketDecision decideTicket(QuicTicketContext context) {
                    return save ? QuicTicketDecision.allow(new byte[] { 42 }) : QuicTicketDecision.ALLOW;
                }

                @Override
                public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> savedSnapshot) {
                    assertEquals(KwikEndpoints.ALPN, context.tls().applicationProtocol());
                    assertEquals("localhost", context.tls().serverName());
                    assertEquals("TLS_AES_128_GCM_SHA256", context.tls().cipherSuite());
                    assertTrue(((InetSocketAddress) context.remoteAddress()).getAddress().isLoopbackAddress());
                    assertSame(version == QuicVersion.V1 ? net.hasor.neta.channel.transport.quic.QuicVersion.V1 : net.hasor.neta.channel.transport.quic.QuicVersion.V2, context.version());
                    if (save) {
                        assertArrayEquals(new byte[] { 42 }, savedSnapshot.orElseThrow());
                    } else {
                        assertTrue(savedSnapshot.isEmpty());
                    }
                    decisions.incrementAndGet();
                    return accept;
                }
            });
        }
        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), pipeline, settings).getListenPort();
            var first = KwikEndpoints.client(port, version).build();
            QuicSessionTicket ticket;
            try {
                first.connect();
                ticket = KwikTicketExchange.awaitTicket(first);
                assertEquals(0xffffffffL, ticket.getTlsSessionTicket().getEarlyDataMaxSize());
                assertEquals(0, decisions.get());
            } finally {
                first.close();
            }
            var resumed = (QuicClientConnectionImpl) KwikEndpoints.client(port, version).sessionTicket(ticket).build();
            try {
                byte[] request = "early-policy\n".getBytes(US_ASCII);
                var streams = resumed.connect(List.of(new QuicClientConnection.StreamEarlyData(request, false)));
                assertEquals(accept, resumed.getEarlyDataStatus() == QuicClientConnectionImpl.EarlyDataStatus.Accepted);
                assertTrue(resumed.getServerCertificateChain().isEmpty());
                assertArrayEquals(request, streams.get(0).getInputStream().readNBytes(request.length));
                assertEquals(mode.equals("constant") ? 0 : 1, decisions.get());
            } finally {
                resumed.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void receivedDatagramReportsActualEncryptionLevel(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var received = new java.util.concurrent.LinkedBlockingQueue<String>();
        var settings = KwikEndpoints.config(version, true).setTicketPolicy(QuicTicketPolicy.ACCEPT).setTpInitialDatagramFrameMaxData(1200);
        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicDatagramChannel channel) {
                    channel.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> {
                        var data = (net.hasor.neta.channel.transport.quic.QuicDatagramMessage) event.getData();
                        try {
                            received.add(new String(data.content().asByteArray(), US_ASCII) + "/" + data.is0RTT());
                        } finally {
                            data.release();
                        }
                    });
                }
            }, settings).getListenPort();
            QuicSessionTicket ticket;
            var initial = KwikEndpoints.client(port, version).enableDatagramExtension().build();
            try {
                initial.connect();
                ticket = KwikTicketExchange.awaitTicket(initial);
            } finally {
                initial.close();
            }
            try (var socket = new KwikDeferredDatagramSocket(true)) {
                var flight = new Flight(socket, new CountDownLatch(1), 1);
                var peer = (QuicClientConnectionImpl) KwikEndpoints.client(port, version).enableDatagramExtension().sessionTicket(ticket).socketFactory(dst -> socket).logger(flight).build();
                try {
                    flight.peer = peer;
                    peer.connect(List.of(new QuicClientConnection.StreamEarlyData(new byte[0], false)));
                    assertEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                    assertEquals("early/true", received.poll(3, TimeUnit.SECONDS));
                    peer.sendDatagram("normal".getBytes(US_ASCII));
                    assertEquals("normal/false", received.poll(3, TimeUnit.SECONDS));
                } finally {
                    peer.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void resumedStreamCanDeliverBothProtectionLevels(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var delivered = new java.util.concurrent.LinkedBlockingQueue<String>();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM).setTicketPolicy(QuicTicketPolicy.ACCEPT);
        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel channel) {
                    channel.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> {
                        var fragment = (net.hasor.neta.channel.transport.quic.QuicMessage) event.getData();
                        try {
                            delivered.add(new String(fragment.content().asByteArray(), US_ASCII) + "/" + fragment.is0RTT());
                        } finally {
                            fragment.release();
                        }
                    });
                }
            }, settings).getListenPort();
            QuicSessionTicket ticket;
            var first = KwikEndpoints.client(port, version).build();
            try {
                first.connect();
                ticket = KwikTicketExchange.awaitTicket(first);
            } finally {
                first.close();
            }
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(port, version).sessionTicket(ticket).build();
            try {
                var streams = peer.connect(List.of(new QuicClientConnection.StreamEarlyData("a".getBytes(US_ASCII), false)));
                assertEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                var output = streams.get(0).getOutputStream();
                output.write('b');
                output.flush();
                assertEquals("a/true", delivered.poll(3, TimeUnit.SECONDS));
                assertEquals("b/false", delivered.poll(3, TimeUnit.SECONDS));
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static ProtoInitializer application(List<String> delivered) {
        return ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
            } else if (ctx.getChannel() instanceof QuicDatagramChannel datagram) {
                ctx.addLastDecoder(new net.hasor.neta.channel.transport.quic.QuicTestDatagramDecoder());
                ctx.addLast(new StringDuplex());
                datagram.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> delivered.add((String) event.getData()));
            }
        };
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void foreignEarlyDatagramsAreDiscardedBeforePromotion(QuicVersion version) throws Exception {
        QuicSessionTicket ticket;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var issuer = KwikEndpoints.serverWithRetryClock(socket, version, new NullLogger())) {
            issuer.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                @Override
                public ApplicationProtocolConnection createConnection(String alpn, QuicConnection peer) {
                    return new ApplicationProtocolConnection() {
                    };
                }

                @Override
                public boolean enableDatagramExtension() {
                    return true;
                }
            });
            issuer.start();
            var initial = KwikEndpoints.client(socket.getLocalPort(), version).enableDatagramExtension().build();
            try {
                initial.connect();
                ticket = KwikTicketExchange.awaitTicket(initial);
                assertEquals(0xffffffffL, ticket.getTlsSessionTicket().getEarlyDataMaxSize());
            } finally {
                initial.close();
            }
        }
        var manager = new NetManager();
        var delivered = new CopyOnWriteArrayList<String>();
        var promoted = new AtomicInteger(-1);
        var pipeline = application(delivered);
        try {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM).setTpInitialDatagramFrameMaxData(1200);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicChannel channel) {
                    promoted.set(channel.getQuicMonitor().getBuffered0RttPacketCount());
                }
                pipeline.config(ctx);
            }, settings);
            assertFalse(offer(listener.getListenPort(), version, ticket, "foreign", new CountDownLatch(1), 3));
            assertEquals(0, promoted.get());
            assertEquals(List.of("ordinary-foreign"), delivered);
        } finally {
            manager.shutdown();
        }
    }

    private static boolean offer(int port, QuicVersion version, QuicSessionTicket ticket, String label, CountDownLatch ready, int count) throws Exception {
        try (var socket = new KwikDeferredDatagramSocket(true)) {
            var trace = new Flight(socket, ready, count);
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(port, version).enableDatagramExtension().sessionTicket(ticket).socketFactory(dst -> socket).logger(trace).build();
            trace.peer = peer;
            try {
                // Request early data in ClientHello. Supply the DATAGRAM to Kwik's 0-RTT sender.
                peer.connect(List.of(new QuicClientConnection.StreamEarlyData(new byte[0], false)));
                assertNotEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                peer.sendDatagram(("ordinary-" + label).getBytes(US_ASCII));
                echo(peer, label);
                trace.checkEarlyPacket();
                return peer.getServerCertificateChain().isEmpty();
            } finally {
                peer.close();
            }
        }
    }

    private static void echo(QuicClientConnection peer, String label) throws Exception {
        var stream = peer.createStream(true);
        var request = (label + "\n").getBytes(US_ASCII);
        stream.getOutputStream().write(request);
        stream.getOutputStream().flush();
        assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
    }

    private static final class Flight extends NullLogger {
        private final KwikDeferredDatagramSocket socket;
        private final CountDownLatch             ready;
        private final List<DatagramPacket>       pending        = new ArrayList<>();
        private final List<AckFrame>             acks           = new ArrayList<>();
        private       boolean                    requested;
        private final List<Long>                 earlyNumbers   = new ArrayList<>();
        private final int                        count;
        private       long                       ordinaryNumber = -1;
        private       QuicClientConnectionImpl   peer;

        Flight(KwikDeferredDatagramSocket socket, CountDownLatch ready, int count) {
            this.count = count;
            this.socket = socket;
            this.ready = ready;
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(DatagramFrame.class::isInstance)) {
                    ordinaryNumber = packet.getPacketNumber();
                }
            }
            var datagram = socket.take();
            if (datagram == null)
                return;
            pending.add(datagram);
            try {
                for (var packet : packets) {
                    if (packet instanceof InitialPacket && !requested) {
                        requested = true;
                        peer.send(new DatagramFrame("early".getBytes(US_ASCII)), EncryptionLevel.ZeroRTT, lost -> {
                        }, true);
                    }
                    if (packet instanceof ZeroRttPacket) {
                        for (var frame : packet.getFrames()) {
                            if (frame instanceof DatagramFrame data) {
                                assertFalse(earlyNumbers.contains(packet.getPacketNumber()));
                                assertArrayEquals("early".getBytes(US_ASCII), data.getData());
                                earlyNumbers.add(packet.getPacketNumber());
                                if (earlyNumbers.size() < count) {
                                    peer.send(new DatagramFrame("early".getBytes(US_ASCII)), EncryptionLevel.ZeroRTT, lost -> {
                                    }, true);
                                }
                            }
                        }
                    }
                }
                if (earlyNumbers.size() == count) {
                    // Kwik sets Requested at the end of sendEarlyData. A loopback reply arriving
                    // earlier can set Accepted first, which the sending thread then overwrites.
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (peer.getEarlyDataStatus() == QuicClientConnectionImpl.EarlyDataStatus.None && System.nanoTime() < deadline) {
                        Thread.sleep(1);
                    }
                    assertEquals(QuicClientConnectionImpl.EarlyDataStatus.Requested, peer.getEarlyDataStatus());

                    ready.countDown();
                    assertTrue(ready.await(3, TimeUnit.SECONDS));
                    for (var queued : pending) {
                        socket.forward(queued);
                    }
                    pending.clear();
                    socket.setDeferred(false);
                }
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket) {
                for (var frame : packet.getFrames())
                    if (frame instanceof AckFrame ack)
                        acks.add(ack);
                notifyAll();
            }
        }

        synchronized void checkEarlyPacket() throws InterruptedException {
            assertEquals(count, earlyNumbers.size());
            assertTrue(earlyNumbers.stream().allMatch(number -> number < ordinaryNumber));
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (acks.stream().flatMap(ack -> ack.getAcknowledgedRanges().stream()).noneMatch(range -> range.contains(ordinaryNumber))) {
                long remaining = end - System.nanoTime();
                assertTrue(remaining > 0, "ordinary DATAGRAM was not acknowledged");
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            for (long number : earlyNumbers) {
                assertTrue(acks.stream().flatMap(ack -> ack.getAcknowledgedRanges().stream()).noneMatch(range -> range.contains(number)));
            }
        }
    }
}
