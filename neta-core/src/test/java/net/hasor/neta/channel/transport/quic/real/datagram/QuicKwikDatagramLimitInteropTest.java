/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.datagram;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicDatagramChannel;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.DatagramFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikDatagramLimitInteropTest {
    private enum Reception {
        NORMAL,
        DELAY,
        DUPLICATE
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,0", "true,V2,0", "false,V1,0", "false,V2,0", "true,V1,1", "true,V2,1", "false,V1,1", "false,V2,1", "true,V1,9", "true,V2,9", "false,V1,9", "false,V2,9", "true,V1,2048", "true,V2,2048", "false,V1,2048", "false,V2,2048" })
    void oneWayDatagramLimit(boolean netaServer, QuicVersion version, int peerLimit) throws Exception {
        exercise(netaServer, version, peerLimit, Reception.NORMAL);
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,DELAY", "true,V2,DELAY", "false,V1,DELAY", "false,V2,DELAY", "true,V1,DUPLICATE", "true,V2,DUPLICATE", "false,V1,DUPLICATE", "false,V2,DUPLICATE" })
    void datagramReceptionAcknowledgment(boolean netaServer, QuicVersion version, Reception mode) throws Exception {
        exercise(netaServer, version, 0, mode);
    }

    private void exercise(boolean netaServer, QuicVersion version, int peerLimit, Reception mode) throws Exception {
        var reception = mode == Reception.NORMAL ? null : new KwikDatagramReception();
        int netaLimit = peerLimit == 0 ? 9 : 0;
        var settings = KwikEndpoints.config(version, netaServer).setTpInitialDatagramFrameMaxData(netaLimit).setTpInitialFrameMaxData(0).setTpInitialMaxStreamDataBidiLocal(0).setTpInitialMaxStreamDataBidiRemote(0).setTpInitialMaxStreamDataUni(0);
        boolean pathLimit = peerLimit == 2048;
        if (pathLimit) {
            settings.setConnectionIdLength(20);
        }
        var connected = new CompletableFuture<QuicChannel>();
        var parent = new CompletableFuture<QuicChannel>();
        var received = new LinkedBlockingQueue<String>();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicDatagramChannel dg) {
                if (mode == Reception.DELAY) {
                    try {
                        Thread.sleep(45);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                parent.complete(dg.getParent());
                ctx.addLastDecoder(new net.hasor.neta.channel.transport.quic.QuicTestDatagramDecoder());
                ctx.addLast(new StringDuplex());
                dg.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> received.add((String) event.getData()));
            }
        };
        Consumer<TransportParameters> configure = tp -> {
            tp.setMaxDatagramFrameSize(peerLimit);
            if (pathLimit) {
                tp.setMaxUdpPayloadSize(1200);
            }
            tp.setInitialMaxData(0);
            tp.setInitialMaxStreamDataBidiLocal(0);
            tp.setInitialMaxStreamDataBidiRemote(0);
            tp.setInitialMaxStreamDataUni(0);
        };
        var fromNeta = new TransportParameterTrace(version, netaServer ? Role.Server : Role.Client);
        var fromKwik = new TransportParameterTrace(version, netaServer ? Role.Client : Role.Server, true);
        var emptyPacketSize = new CompletableFuture<Integer>();
        var largestPacketSize = new CompletableFuture<Integer>();
        var largestUdp = new AtomicInteger();
        var trace = new NullLogger() {
            @Override
            public void decrypted(String label, byte[] cleartext) {
                if (reception != null) {
                    reception.decrypted(label, cleartext);
                }
            }

            @Override
            public void received(Instant time, int datagram, QuicPacket packet) {
                if (reception != null) {
                    reception.received(packet);
                }
                fromNeta.received(time, datagram, packet);
                if (pathLimit) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof DatagramFrame dg) {
                            (dg.getData().length == 0 ? emptyPacketSize : largestPacketSize).complete(packet.getSize());
                        }
                    }
                }
            }

            @Override
            public void sent(Instant time, List<QuicPacket> packets) {
                if (reception != null) {
                    reception.sent(packets);
                }
                fromKwik.sent(time, packets);
            }
        };
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
            @Override
            public void send(DatagramPacket packet) throws IOException {
                if (reception != null && reception.capture(packet, super::send)) {
                    return;
                }
                super.send(packet);
            }

            @Override
            public void receive(DatagramPacket packet) throws IOException {
                super.receive(packet);
                if (pathLimit && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                    largestUdp.accumulateAndGet(packet.getLength(), Math::max);
                }
            }
        }) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnection peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), init, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).connectionIdLength(8).enableDatagramExtension().build();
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
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), init, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                var peerParameters = fromKwik.awaitParameters();
                assertLimits(peerParameters, peerLimit);
                if (pathLimit) {
                    assertEquals(1200, peerParameters.getMaxUdpPayloadSize());
                    QuicPathTestSupport.verifyFragmentationOption(channel);
                }
                var netaParameters = fromNeta.awaitParameters();
                assertLimits(netaParameters, netaLimit);
                assertTrue(channel.isSupportDatagram());
                assertEquals(KwikEndpoints.ALPN, channel.getSslContext().getApplicationProtocol());
                assertEquals(peerLimit, channel.getDatagramFrameSize());
                if (reception != null) {
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    reception.verify(mode == Reception.DELAY, (QuicConnectionImpl) peer, received, netaParameters.getAckDelayExponent());
                }
                var dg = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                assertSame(channel, parent.get(3, TimeUnit.SECONDS));
                if (peerLimit == 0) {
                    if (reception == null) {
                        peer.sendDatagram(new byte[0]);
                        // Kwik's application API reserves three header bytes even for this two-byte header.
                        ((QuicConnectionImpl) peer).send(new DatagramFrame("one-way".getBytes(US_ASCII)), lost -> {
                        }, true);
                        String first = received.poll(3, TimeUnit.SECONDS);
                        String second = received.poll(3, TimeUnit.SECONDS);
                        assertNotNull(first);
                        assertNotNull(second);
                        assertTrue(List.of(first, second).containsAll(List.of("", "one-way")));
                    }
                    assertThrows(ExecutionException.class, () -> dg.sendData("x").get(2, TimeUnit.SECONDS));
                } else {
                    peer.setDatagramHandler(data -> received.add(new String(data, US_ASCII)));
                    String largest = pathLimit ? "a".repeat(1171) : peerLimit == 1 ? "" : "one-way";
                    assertThrows(ExecutionException.class, () -> dg.sendData(largest + "!").get(2, TimeUnit.SECONDS));
                    dg.sendData("").get(2, TimeUnit.SECONDS);
                    assertEquals("", received.poll(3, TimeUnit.SECONDS));
                    if (!largest.isEmpty()) {
                        dg.sendData(largest).get(2, TimeUnit.SECONDS);
                        assertEquals(largest, received.poll(3, TimeUnit.SECONDS));
                    }
                }
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                if (pathLimit) {
                    assertTrue(emptyPacketSize.get(2, TimeUnit.SECONDS) >= 42);
                    assertEquals(1200, largestPacketSize.get(2, TimeUnit.SECONDS));
                    assertEquals(1200, largestUdp.get());
                }
                channel.close().get(3, TimeUnit.SECONDS);
            } finally {
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    server.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertLimits(TransportParameters parameters, int limit) {
        assertEquals(limit, parameters.getMaxDatagramFrameSize());
        assertEquals(0, parameters.getInitialMaxData());
        assertEquals(0, parameters.getInitialMaxStreamDataBidiLocal());
        assertEquals(0, parameters.getInitialMaxStreamDataBidiRemote());
        assertEquals(0, parameters.getInitialMaxStreamDataUni());
    }
}
