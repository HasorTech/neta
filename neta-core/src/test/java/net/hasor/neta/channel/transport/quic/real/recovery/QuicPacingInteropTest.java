/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicPacingInteropTest {
    private static final long   WINDOW            = 96_000;
    private static final long   FIRST_RTT_MILLIS  = 100;
    private static final long   SECOND_RTT_MILLIS = 104;
    private static final double RTT_MILLIS        = (7 * FIRST_RTT_MILLIS + SECOND_RTT_MILLIS) / 8.0;
    private static final long   BASE_BURST        = 12_000;

    private static class PeerSocket extends DatagramSocket {
        volatile boolean hold;

        PeerSocket() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            if (!hold) {
                super.send(packet);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,v1", "true,v1", "false,v2", "true,v2" })
    void pacedFlightUsesInitialBurstAndRttBasedRefill(boolean server, String version) throws Exception {
        QuicVersion wireVersion = version.equals("v1") ? QuicVersion.V1 : QuicVersion.V2;
        QuicSoConfig config = KwikEndpoints.config(wireVersion, server).setStreamMode(QuicChannelMode.STREAM);
        CompletableFuture<QuicChannel> connected = new CompletableFuture<>();
        NetManager manager = new NetManager();
        var arrivals = new LinkedBlockingQueue<long[]>();
        try (var socket = new PeerSocket()) {
            var logger = new NullLogger() {
                @Override
                public void received(Instant arrival, int datagram, QuicPacket packet) {
                    if (socket.hold && packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(StreamFrame.class::isInstance)) {
                        arrivals.add(new long[] { 0, packet.getSize(), packet.getPacketNumber() });
                    }
                }
            };
            QuicClientConnection client = null;
            ServerConnector listener = null;
            try {
                QuicChannel connection;
                if (server) {
                    NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                    }, config);
                    KwikEndpoints.onConnection(listen, connected::complete);
                    client = KwikEndpoints.client(listen.getListenPort(), wireVersion).socketFactory(destination -> socket).logger(logger).build();
                    client.connect();
                    connection = connected.get(8, TimeUnit.SECONDS);
                } else {
                    listener = KwikEndpoints.server(socket, wireVersion, logger);
                    listener.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    });
                    listener.start();
                    connection = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), context -> {
                    }, config).get(8, TimeUnit.SECONDS);
                }
                connection.ping(3000).get(4, TimeUnit.SECONDS);
                QuicStreamChannel stream = connection.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                // Seed the recovery inputs after handshake so the real UDP flight
                // starts with a grown window and a fractional RTT estimate.
                QuicPacketNumberTestSupport.prepareSlowStartPacing(connection, WINDOW, FIRST_RTT_MILLIS, SECOND_RTT_MILLIS);
                socket.hold = true;
                Future<?> output = stream.sendData(ByteBuf.wrap(new byte[60_000]));
                List<long[]> packets = new ArrayList<>();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (packets.size() < 48) {
                    long[] packet = arrivals.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    if (packet == null) {
                        break;
                    }
                    packets.add(packet);
                }
                assertEquals(48, packets.size());
                // Kwik can read a backlog in one burst. While ACKs are withheld, match the
                // peer's STREAM packets to the sender's recovery timestamps by packet number.
                var sent = QuicPacketNumberTestSupport.applicationSendTimesMillis(connection);
                packets.sort(Comparator.comparingLong(packet -> packet[2]));
                for (long[] packet : packets) {
                    Long millis = sent.remove(packet[2]);
                    assertNotNull(millis, "Missing or duplicate STREAM packet " + packet[2]);
                    packet[0] = TimeUnit.MILLISECONDS.toNanos(millis);
                }
                long peak5ms = peakBytes(packets, TimeUnit.MILLISECONDS.toNanos(5));
                // The first burst is at most 12 KB. At 1.25 * 96 KB / 100.5 ms,
                // 5 ms can add 6 KB. Allow three full-sized packets for scheduler
                // and millisecond quantization in the recovery clock.
                long bound5ms = BASE_BURST + (long) Math.ceil(WINDOW * 1.25 * 5 / RTT_MILLIS) + 3_600;
                long bytes = packets.stream().mapToLong(packet -> packet[1]).sum();
                long elapsed = packets.get(packets.size() - 1)[0] - packets.get(0)[0];
                long minNanos = (long) (Math.max(0, bytes - BASE_BURST - 3_600) * RTT_MILLIS * 1_000_000 / (WINDOW * 1.25));
                System.out.println("PACING_OBSERVATION role=" + (server ? "server" : "client") + " version=" + version + " cwnd=" + WINDOW + " srtt_ms=" + RTT_MILLIS + " peak_5ms=" + peak5ms + " bound_5ms=" + bound5ms + " bytes=" + bytes + " elapsed_ns=" + elapsed + " minimum_ns=" + minNanos);
                for (long[] packet : packets) {
                    System.out.println("PACING_PACKET " + (packet[0] - packets.get(0)[0]) + " " + packet[1] + " " + packet[2]);
                }
                assertTrue(peak5ms <= bound5ms, () -> "peak=" + peak5ms + " bound=" + bound5ms);
                assertTrue(elapsed >= minNanos, () -> "elapsed=" + elapsed + " minimum=" + minNanos + " bytes=" + bytes);
                socket.hold = false;
                output.get(5, TimeUnit.SECONDS);
                connection.ping(3000).get(4, TimeUnit.SECONDS);
            } finally {
                socket.hold = false;
                if (client != null) {
                    client.close();
                }
                if (listener != null) {
                    KwikEndpoints.closeTestServer(listener);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static long peakBytes(List<long[]> packets, long intervalNanos) {
        int start = 0;
        long total = 0;
        long peak = 0;
        for (int end = 0; end < packets.size(); end++) {
            total += packets.get(end)[1];
            while (packets.get(end)[0] - packets.get(start)[0] > intervalNanos) {
                total -= packets.get(start++)[1];
            }
            peak = Math.max(peak, total);
        }
        return peak;
    }
}
