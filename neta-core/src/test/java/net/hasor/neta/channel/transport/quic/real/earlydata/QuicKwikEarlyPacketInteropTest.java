/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.earlydata;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.QuicEarlyData;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.frame.DatagramFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.*;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.ServerConnectionConfig;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikEarlyPacketInteropTest {
    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void earlyPacketCodecPreservesEmptyDatagram(QuicVersion version) throws Exception {
        var trace = new ReceivingTrace();
        var received = new CompletableFuture<byte[]>();
        var limits = ServerConnectionConfig.builder().retryRequired(false).maxBidirectionalStreamBufferSize(1_000_000).maxUnidirectionalStreamBufferSize(1_000_000).maxConnectionBufferSize(10_000_000).maxOpenPeerInitiatedBidirectionalStreams(100).maxOpenPeerInitiatedUnidirectionalStreams(10).build();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(limits).build()) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                @Override
                public ApplicationProtocolConnection createConnection(String alpn, QuicConnection peer) {
                    peer.setDatagramHandler(received::complete);
                    return new ApplicationProtocolConnection() {
                    };
                }

                @Override
                public boolean enableDatagramExtension() {
                    return true;
                }
            });
            server.start();
            var initial = KwikEndpoints.client(socket.getLocalPort(), version).enableDatagramExtension().build();
            QuicSessionTicket ticket;
            try {
                initial.connect();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                while (initial.getNewSessionTickets().isEmpty() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertFalse(initial.getNewSessionTickets().isEmpty());
                ticket = initial.getNewSessionTickets().get(0);
                assertEquals(0xffffffffL, ticket.getTlsSessionTicket().getEarlyDataMaxSize());
            } finally {
                initial.close();
            }
            trace.observeResumption = true;
            try (var firstFlight = new FirstFlightSocket(version, ticket)) {
                var peer = (QuicClientConnectionImpl) KwikEndpoints.client(socket.getLocalPort(), version).enableDatagramExtension().sessionTicket(ticket).logger(firstFlight.logger()).socketFactory(destination -> firstFlight).build();
                try {
                    peer.connect(List.of(new QuicClientConnection.StreamEarlyData(new byte[] { 1 }, true)));
                    firstFlight.replaced.get(3, TimeUnit.SECONDS);
                    assertTrue(peer.getServerCertificateChain().isEmpty());
                    assertEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                    assertTrue(trace.beforeFinished.get(3, TimeUnit.SECONDS));
                    assertArrayEquals(new byte[0], received.get(3, TimeUnit.SECONDS));
                    trace.observePing = true;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (!trace.ping.isDone() && System.nanoTime() < deadline) {
                        peer.ping();
                        Thread.sleep(50);
                    }
                    assertTrue(trace.ping.isDone(), "Kwik server did not acknowledge a 1-RTT PING");
                } finally {
                    peer.close();
                }
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void netaSendsEarlyDatagramOrUnidirectionalStream(QuicVersion version, boolean datagram) throws Exception {
        var received = new CompletableFuture<byte[]>();
        var earlyFrame = new CompletableFuture<byte[]>();
        var trace = new NullLogger() {
            @Override
            public void received(Instant time, int datagramNumber, QuicPacket packet) {
                if (!(packet instanceof ZeroRttPacket)) {
                    return;
                }
                for (var frame : packet.getFrames()) {
                    if (datagram && frame instanceof DatagramFrame dg) {
                        earlyFrame.complete(dg.getData());
                    } else if (!datagram && frame instanceof tech.kwik.core.frame.StreamFrame sf && sf.getStreamId() == 2 && sf.isFinal()) {
                        earlyFrame.complete(sf.getStreamData());
                    }
                }
            }
        };
        var limits = ServerConnectionConfig.builder().retryRequired(false).maxUnidirectionalStreamBufferSize(65536).maxConnectionBufferSize(65536).maxOpenPeerInitiatedUnidirectionalStreams(10).build();
        var manager = new net.hasor.neta.channel.NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(limits).build()) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                @Override
                public boolean enableDatagramExtension() {
                    return true;
                }

                @Override
                public ApplicationProtocolConnection createConnection(String protocol, QuicConnection peer) {
                    peer.setDatagramHandler(received::complete);
                    return new ApplicationProtocolConnection() {
                        @Override
                        public void acceptPeerInitiatedStream(tech.kwik.core.QuicStream stream) {
                            try {
                                received.complete(stream.getInputStream().readAllBytes());
                            } catch (IOException ex) {
                                received.completeExceptionally(ex);
                            }
                        }
                    };
                }
            });
            server.start();
            var config = KwikEndpoints.config(version, false).setTpInitialDatagramFrameMaxData(1200);
            var address = socket.getLocalSocketAddress();
            var first = manager.connectAsync(address, ctx -> {
            }, config).get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (QuicTlsTestSupport.clientTicketCount(config, socket.getLocalPort()) == 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(QuicTlsTestSupport.clientTicketCount(config, socket.getLocalPort()) > 0);
            first.close().get(3, TimeUnit.SECONDS);
            byte[] body = { 17, 23, 42 };
            config.setEarlyData(datagram ? QuicEarlyData.datagram(body) : QuicEarlyData.unidirectional(body).fin());
            var second = manager.connectAsync(address, ctx -> {
            }, config).get(5, TimeUnit.SECONDS);
            assertArrayEquals(body, earlyFrame.get(3, TimeUnit.SECONDS));
            assertArrayEquals(body, received.get(3, TimeUnit.SECONDS));
            second.close().get(3, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    private static final class FirstFlightSocket extends DatagramSocket {
        private final net.hasor.neta.channel.transport.quic.QuicVersion version;
        private final byte[]                                            psk;
        private final List<DatagramPacket>                              firstFlight = new ArrayList<>();
        private       byte[]                                            clientHello;
        final         CompletableFuture<Void>                           replaced    = new CompletableFuture<>();

        FirstFlightSocket(QuicVersion version, QuicSessionTicket ticket) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = version == QuicVersion.V1 ? net.hasor.neta.channel.transport.quic.QuicVersion.V1 : net.hasor.neta.channel.transport.quic.QuicVersion.V2;
            psk = ticket.getTlsSessionTicket().getPSK();
        }

        @Override
        public synchronized void send(DatagramPacket packet) throws IOException {
            if (replaced.isDone()) {
                super.send(packet);
                return;
            }
            int start = packet.getOffset();
            byte[] data = Arrays.copyOfRange(packet.getData(), start, start + packet.getLength());
            firstFlight.add(new DatagramPacket(data, data.length, packet.getSocketAddress()));
        }

        NullLogger logger() {
            return new NullLogger() {
                @Override
                public void sent(Instant sent, List<QuicPacket> packets) {
                    rewriteIfReady(packets);
                }
            };
        }

        private synchronized void rewriteIfReady(List<QuicPacket> packets) {
            if (replaced.isDone()) {
                return;
            }
            try {
                int offset = 0;
                boolean containsInitial = false;
                for (var packet : packets) {
                    if (packet instanceof InitialPacket) {
                        containsInitial = true;
                        if (clientHello == null) {
                            clientHello = packet.getFrames().stream().filter(CryptoFrame.class::isInstance).map(CryptoFrame.class::cast).filter(frame -> frame.getOffset() == 0).map(CryptoFrame::getStreamData).findFirst().orElse(null);
                        }
                    } else if (packet instanceof ZeroRttPacket early) {
                        assertNotNull(clientHello);
                        int last = firstFlight.size() - 1;
                        var udp = firstFlight.get(last);
                        byte[] replacement = encode(early, 0);
                        int end = offset + packet.getSize();
                        int length = udp.getLength() - packet.getSize() + replacement.length;
                        if (containsInitial && length < 1200) {
                            replacement = encode(early, 1200 - length);
                        }
                        var payload = Arrays.copyOf(udp.getData(), udp.getLength() - packet.getSize() + replacement.length);
                        System.arraycopy(replacement, 0, payload, offset, replacement.length);
                        System.arraycopy(udp.getData(), end, payload, offset + replacement.length, udp.getLength() - end);
                        firstFlight.set(last, new DatagramPacket(payload, payload.length, udp.getSocketAddress()));
                        for (var queued : firstFlight) {
                            super.send(queued);
                        }
                        firstFlight.clear();
                        replaced.complete(null);
                        return;
                    }
                    offset += packet.getSize();
                }
            } catch (Exception | AssertionError failure) {
                replaced.completeExceptionally(failure);
            }
        }

        private byte[] encode(ZeroRttPacket early, int padding) throws Exception {
            return QuicTlsTestSupport.encodeEmptyEarlyDatagram(version, psk, clientHello, early.getDestinationConnectionId(), early.getSourceConnectionId(), early.getPacketNumber(), padding);
        }
    }

    private static final class ReceivingTrace extends NullLogger {
        volatile      boolean                    observeResumption;
        volatile      boolean                    observePing;
        private       boolean                    finished;
        private final Set<Long>                  pingPackets    = ConcurrentHashMap.newKeySet();
        final         CompletableFuture<Boolean> beforeFinished = new CompletableFuture<>();
        final         CompletableFuture<Void>    ping           = new CompletableFuture<>();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (!observeResumption) {
                return;
            }
            for (var frame : packet.getFrames()) {
                if (packet instanceof HandshakePacket && frame instanceof CryptoFrame crypto && crypto.getOffset() == 0 && crypto.getStreamData()[0] == 20) {
                    finished = true;
                }
                if (packet instanceof ZeroRttPacket && frame instanceof DatagramFrame datagramFrame) {
                    beforeFinished.complete(!finished && datagramFrame.getData().length == 0);
                }
                if (observePing && packet instanceof ShortHeaderPacket && frame instanceof PingFrame) {
                    pingPackets.add(packet.getPacketNumber());
                }
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            if (!pingPackets.isEmpty()) {
                for (var packet : packets) {
                    if (packet instanceof ShortHeaderPacket) {
                        for (var frame : packet.getFrames()) {
                            if (frame instanceof AckFrame ack && ack.getAckedPacketNumbers().anyMatch(pingPackets::contains)) {
                                ping.complete(null);
                            }
                        }
                    }
                }
            }
        }
    }
}
