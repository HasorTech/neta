/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.datagram;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.DatagramFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikDatagramLossInteropTest {
    private static final byte[] VERIFY = "verify".getBytes(US_ASCII);

    @ParameterizedTest
    @CsvSource({ "true,V1,true", "true,V2,true", "false,V1,true", "false,V2,true", "true,V1,false", "true,V2,false", "false,V1,false", "false,V2,false" })
    void lossReducesWindowWithoutResendingDatagram(boolean netaServer, QuicVersion version, boolean timer) throws Exception {
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        try (var socket = new KwikFeedbackSocket(gate)) {
            var trace = new LossTrace(socket, timer, gate);
            exchange(netaServer, version, socket, trace, tp -> {
            }, (channel, peer) -> {
                awaitIdleWindow(channel);
                var datagram = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                gate.arm((QuicConnectionImpl) peer, (packet, size) -> trace.discardFirst(packet));
                var monitor = channel.getQuicMonitor();
                long window = monitor.getCongestionWindow();
                if (timer) {
                    datagram.sendData(ByteBuf.wrap(new byte[1000])).get(3, TimeUnit.SECONDS);
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    var ack = trace.timeAck.get(3, TimeUnit.SECONDS);
                    long distance = ack.getLargestAcknowledged() - trace.dropped;
                    assertTrue(distance > 0 && distance < 3, "packet threshold could explain loss: " + distance);
                    assertFalse(ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(trace.dropped)));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (monitor.getSsthresh() >= window && System.nanoTime() < deadline) {
                        Thread.sleep(2);
                    }
                } else {
                    assertEquals(12_000, window);
                    assertEquals(0, monitor.getBytesInFlight());
                    socket.measureLargeDatagrams();
                    fillWindow(channel, datagram, trace);
                }
                assertTrue(monitor.getSsthresh() < window);
                datagram.sendData(ByteBuf.wrap(VERIFY)).get(3, TimeUnit.SECONDS);
                assertEquals(timer ? List.of() : IntStream.range(1, 32).boxed().toList(), trace.verified.get(4, TimeUnit.SECONDS));
                if (timer) {
                    assertEquals(1000, trace.droppedPayloadSize);
                } else {
                    assertEquals(1200, trace.droppedPacketSize);
                    var datagramSizes = socket.largeDatagramSizes();
                    assertTrue(datagramSizes.getCount() >= 32);
                    assertEquals(1200, datagramSizes.getMin());
                    assertEquals(1200, datagramSizes.getMax());
                }
                socket.release();
                channel.ping(2000).get(3, TimeUnit.SECONDS);
            });
        }
    }

    @FunctionalInterface
    private interface Exchange {
        void run(QuicChannel channel, QuicConnection peer) throws Exception;
    }

    private void exchange(boolean netaServer, QuicVersion version, KwikFeedbackSocket socket, NullLogger trace, Consumer<TransportParameters> configure, Exchange test) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM).setTpInitialDatagramFrameMaxData(1200);
        try {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                QuicConnection peer;
                if (netaServer) {
                    // Reordered handshake fragments must not shrink the window before the loss gate opens.
                    var certificate = KwikTransportPeer.useCompactServerCertificate(settings.getSslConfig());
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    }, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version, certificate).socketFactory(dst -> socket).logger(trace).enableDatagramExtension().build();
                    KwikTransportPeer.configureClientTransportParameters(client, version, configure);
                    client.connect();
                    peer = client;
                    channel = connected.get(5, TimeUnit.SECONDS);
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    server = KwikTransportPeer.open(socket, version, configure, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                        @Override
                        public boolean enableDatagramExtension() {
                            return true;
                        }

                        @Override
                        public ApplicationProtocolConnection createConnection(String protocol, QuicConnection connection) {
                            accepted.complete(connection);
                            return new ApplicationProtocolConnection() {
                            };
                        }
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                test.run(channel, peer);
                channel.close().get(3, TimeUnit.SECONDS);
            } finally {
                socket.release();
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    KwikEndpoints.closeTestServer(server);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private void fillWindow(QuicChannel channel, QuicDatagramChannel datagram, LossTrace trace) throws Exception {
        int payloadSize = fullSizePayload(channel);
        List<Future<?>> writes = new ArrayList<>();
        for (int id = 0; id < 32; id++) {
            byte[] payload = new byte[payloadSize];
            payload[1] = (byte) id;
            writes.add(datagram.sendData(ByteBuf.wrap(payload)));
        }
        trace.probe.get(4, TimeUnit.SECONDS);
        assertTrue(writes.get(9).isDone());
        assertFalse(writes.get(10).isDone());
        assertEquals(12_000, channel.getQuicMonitor().getCongestionWindow());
        assertTrue(channel.getQuicMonitor().getBytesInFlight() > 12_000);
        trace.socket.release();
        for (var write : writes) {
            write.get(5, TimeUnit.SECONDS);
        }

        // A completed write only means the datagram was sent. Wait for ACKs to free
        // one packet in the congestion window before sending the final PING.
        var monitor = channel.getQuicMonitor();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (monitor.getCongestionWindow() - monitor.getBytesInFlight() < 1200 && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertTrue(monitor.getCongestionWindow() - monitor.getBytesInFlight() >= 1200, "no send credit after releasing ACKs");
        channel.ping(2000).get(3, TimeUnit.SECONDS);
    }

    private static void awaitIdleWindow(QuicChannel channel) throws Exception {
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        // The ACK for our PING can precede the ACK for post-handshake control packets.
        var monitor = channel.getQuicMonitor();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (monitor.getBytesInFlight() != 0 && System.nanoTime() < deadline)
            Thread.sleep(2);
        assertEquals(0, monitor.getBytesInFlight(), "initial flight still occupies the congestion window");
    }

    private static int fullSizePayload(QuicChannel channel) {
        int packetSize = QuicPacketNumberTestSupport.applicationPacketSize(channel, 3 + 1000);
        return 1000 + (1200 - packetSize);
    }

    private enum PriorityCase {
        EQUAL,
        HIGH_FIRST,
        STREAM_HIGH,
        DATAGRAM_HIGH,
        BLOCKED
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,EQUAL", "true,V2,EQUAL", "false,V1,EQUAL", "false,V2,EQUAL", "true,V1,HIGH_FIRST", "true,V2,HIGH_FIRST", "false,V1,HIGH_FIRST", "false,V2,HIGH_FIRST", "true,V1,STREAM_HIGH", "true,V2,STREAM_HIGH", "false,V1,STREAM_HIGH", "false,V2,STREAM_HIGH", "true,V1,DATAGRAM_HIGH", "true,V2,DATAGRAM_HIGH", "false,V1,DATAGRAM_HIGH", "false,V2,DATAGRAM_HIGH", "true,V1,BLOCKED", "true,V2,BLOCKED", "false,V1,BLOCKED", "false,V2,BLOCKED" })
    void priorityOrdersAvailableWrites(boolean netaServer, QuicVersion version, PriorityCase scenario) throws Exception {
        try (var socket = new KwikFeedbackSocket()) {
            var trace = new PriorityTrace(socket);
            exchange(netaServer, version, socket, trace, tp -> {
                if (scenario == PriorityCase.BLOCKED) {
                    tp.setInitialMaxStreamDataBidiLocal(0);
                    tp.setInitialMaxStreamDataBidiRemote(0);
                    tp.setInitialMaxStreamDataUni(0);
                }
            }, (channel, peer) -> {
                var datagram = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                if (scenario == PriorityCase.BLOCKED) {
                    var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                    stream.setPriority(0);
                    var blocked = stream.sendRawData(new byte[] { 'S' });
                    datagram.setPriority(7);
                    datagram.sendData(ByteBuf.wrap(new byte[] { 'D' })).get(3, TimeUnit.SECONDS);
                    assertEquals("D", trace.events.poll(3, TimeUnit.SECONDS));
                    assertFalse(blocked.isDone());
                    return;
                }
                boolean mixed = scenario == PriorityCase.STREAM_HIGH || scenario == PriorityCase.DATAGRAM_HIGH;
                var stream = mixed ? channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS) : null;
                assertThrows(IllegalArgumentException.class, () -> datagram.setPriority(-1));
                assertThrows(IllegalArgumentException.class, () -> datagram.setPriority(8));
                // Use a different priority from all contenders so the last filler cannot satisfy the readiness check.
                assertSame(datagram, datagram.setPriority(6));
                awaitIdleWindow(channel);
                int size = fullSizePayload(channel);
                for (int i = 0; i < 10; i++) {
                    byte[] data = new byte[size];
                    data[0] = (byte) i;
                    datagram.sendData(ByteBuf.wrap(data)).get(3, TimeUnit.SECONDS);
                }
                trace.full.get(3, TimeUnit.SECONDS);
                Future<?> first;
                Future<?> second;
                String order;
                if (mixed) {
                    boolean streamHigh = scenario == PriorityCase.STREAM_HIGH;
                    stream.setPriority(streamHigh ? 0 : 7);
                    datagram.setPriority(streamHigh ? 7 : 0);
                    first = stream.sendRawData(new byte[] { 'S' });
                    second = datagram.sendData(ByteBuf.wrap(new byte[] { 'D' }));
                    order = streamHigh ? "SD" : "DS";
                } else {
                    boolean equal = scenario == PriorityCase.EQUAL;
                    first = datagram.sendData(QuicDatagramMessage.of(ByteBuf.wrap(new byte[] { 'L' })).withPriority(equal ? 3 : 7));
                    second = datagram.sendData(QuicDatagramMessage.of(ByteBuf.wrap(new byte[] { 'H' })).withPriority(equal ? 3 : 0));
                    order = equal ? "LH" : "HL";
                }
                int readyPriority = switch (scenario) {
                    case EQUAL -> 3;
                    case STREAM_HIGH -> 7;
                    case DATAGRAM_HIGH, HIGH_FIRST -> 0;
                    case BLOCKED -> throw new AssertionError(scenario);
                };
                QuicTlsTestSupport.awaitDatagramPriority(channel, readyPriority);
                assertFalse(first.isDone());
                assertFalse(second.isDone());
                socket.release();
                first.get(3, TimeUnit.SECONDS);
                second.get(3, TimeUnit.SECONDS);
                assertEquals(order, trace.events.poll(3, TimeUnit.SECONDS) + trace.events.poll(3, TimeUnit.SECONDS));
            });
        }
    }

    private static final class PriorityTrace extends NullLogger {
        final KwikFeedbackSocket          socket;
        final CompletableFuture<Void>     full   = new CompletableFuture<>();
        final LinkedBlockingQueue<String> events = new LinkedBlockingQueue<>(16);
        int count;

        PriorityTrace(KwikFeedbackSocket socket) {
            this.socket = socket;
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof DatagramFrame dg) {
                    byte[] data = dg.getData();
                    if (data.length >= 1000) {
                        socket.holdFeedback(true);
                        if (++count == 10)
                            full.complete(null);
                    } else {
                        events.add(new String(data, US_ASCII));
                    }
                } else if (frame instanceof StreamFrame stream && stream.getStreamData().length > 0) {
                    events.add(new String(stream.getStreamData(), US_ASCII));
                }
            }
        }
    }

    private static final class LossTrace extends NullLogger {
        final    KwikFeedbackSocket               socket;
        final    boolean                          timer;
        final    KwikApplicationReceiveGate       gate;
        final    List<Integer>                    received = new ArrayList<>();
        final    CompletableFuture<Void>          probe    = new CompletableFuture<>();
        final    CompletableFuture<AckFrame>      timeAck  = new CompletableFuture<>();
        final    CompletableFuture<List<Integer>> verified = new CompletableFuture<>();
        volatile long                             dropped  = -1;
        int droppedPacketSize;
        int droppedPayloadSize;

        LossTrace(KwikFeedbackSocket socket, boolean timer, KwikApplicationReceiveGate gate) {
            this.socket = socket;
            this.timer = timer;
            this.gate = gate;
        }

        @Override
        public void secret(String label, byte[] value) {
            this.gate.secret(label, value);
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            this.gate.received(packet);
        }

        boolean discardFirst(QuicPacket packet) {
            if (!(packet instanceof ShortHeaderPacket))
                return false;
            for (var frame : packet.getFrames()) {
                if (frame instanceof DatagramFrame dg) {
                    byte[] payload = dg.getData();
                    if (dropped < 0) {
                        droppedPacketSize = packet.getSize();
                        droppedPayloadSize = payload.length;
                        dropped = packet.getPacketNumber();
                        socket.holdFeedback(!timer);
                        return true;
                    }
                    if (Arrays.equals(VERIFY, payload)) {
                        verified.complete(received.stream().sorted().toList());
                    } else if (!timer && packet.getSize() != 1200) {
                        verified.completeExceptionally(new AssertionError("unexpected DATAGRAM packet size " + packet.getSize()));
                    } else {
                        received.add((payload[0] & 0xff) * 256 + (payload[1] & 0xff));
                    }
                } else if (frame instanceof PingFrame && !received.isEmpty()) {
                    probe.complete(null);
                }
            }
            return false;
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            if (!timer || dropped < 0 || timeAck.isDone())
                return;
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof AckFrame ack && ack.getLargestAcknowledged() > dropped) {
                            socket.holdFeedback(true);
                            timeAck.complete(ack);
                            return;
                        }
                    }
                }
            }
        }
    }
}
