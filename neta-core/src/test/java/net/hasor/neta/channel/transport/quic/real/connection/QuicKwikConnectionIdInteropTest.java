/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikConnectionIdInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,0", "V1,1", "V2,0", "V2,1" })
    void serverAuthenticatesShortInitialSourceId(QuicVersion version, int length) throws Exception {
        var manager = new NetManager();
        try {
            var connected = new LinkedBlockingQueue<QuicChannel>();
            var config = KwikEndpoints.config(version, true).setConnectionIdLength(length);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            KwikEndpoints.onConnection(listener, connected::add);
            var peer = connect(listener.getListenPort(), version, length);
            try {
                assertPing(connected);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void boundListenerPreservesCidLengthAcrossConnections(QuicVersion version) throws Exception {
        var manager = new NetManager();
        try {
            var connected = new LinkedBlockingQueue<QuicChannel>();
            var config = KwikEndpoints.config(version, true).setConnectionIdLength(12);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            KwikEndpoints.onConnection(listener, connected::add);
            var first = connect(listener.getListenPort(), version, 12);
            try {
                var firstChannel = assertPing(connected);
                config.setConnectionIdLength(1);
                firstChannel.ping(2000).get(3, TimeUnit.SECONDS);
                var second = connect(listener.getListenPort(), version, 12);
                try {
                    assertPing(connected);
                    firstChannel.ping(2000).get(3, TimeUnit.SECONDS);
                } finally {
                    second.close();
                }
            } finally {
                first.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void twoClientConnectionsCanShareAnIndependentListener(QuicVersion version) throws Exception {
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var peer = KwikEndpoints.server(socket, version)) {
            var accepted = new LinkedBlockingQueue<tech.kwik.core.QuicConnection>();
            peer.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                accepted.add(connection);
                return new ApplicationProtocolConnection() {
                };
            });
            peer.start();
            var settings = KwikEndpoints.config(version, false);
            var one = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
            }, settings);
            var two = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
            }, settings);
            var first = (QuicChannel) one.get(4, TimeUnit.SECONDS);
            var second = (QuicChannel) two.get(4, TimeUnit.SECONDS);
            first.ping(3000).get(4, TimeUnit.SECONDS);
            second.ping(3000).get(4, TimeUnit.SECONDS);
            assertNotEquals(first.getChannelId(), second.getChannelId());
            var firstPeer = accepted.poll(4, TimeUnit.SECONDS);
            var secondPeer = accepted.poll(4, TimeUnit.SECONDS);
            assertNotNull(firstPeer);
            assertNotNull(secondPeer);
            assertNotSame(firstPeer, secondPeer);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,0", "V2,0", "V1,8", "V2,8" })
    void listenerDemultiplexesOnlyDistinctCids(QuicVersion version, int length) throws Exception {
        var manager = new NetManager();
        var connected = new LinkedBlockingQueue<QuicChannel>();
        var incoming = new AtomicInteger();
        var firstTrace = new CidTrace();
        var secondTrace = new CidTrace();
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var firstSocket = new DatagramSocket(loopback); var secondSocket = new DatagramSocket(loopback) {
            @Override
            public void receive(DatagramPacket packet) throws IOException {
                super.receive(packet);
                incoming.incrementAndGet();
            }
        }) {
            var config = KwikEndpoints.config(version, true).setConnectionIdLength(length);
            var listener = manager.bind(loopback, ctx -> {
            }, config);
            KwikEndpoints.onConnection(listener, connected::add);
            int port = listener.getListenPort();
            assertNotEquals(firstSocket.getLocalPort(), secondSocket.getLocalPort());
            var first = KwikEndpoints.client(port, version).socketFactory(dst -> firstSocket).logger(firstTrace).build();
            try {
                first.connect();
                var active = assertPing(connected);
                assertEquals(length, firstTrace.sourceId.get(2, TimeUnit.SECONDS).length);
                var second = KwikEndpoints.client(port, version).socketFactory(dst -> secondSocket).logger(secondTrace).connectTimeout(Duration.ofSeconds(2)).build();
                try {
                    if (length == 0) {
                        assertThrows(IOException.class, second::connect);
                        assertTrue(secondTrace.sentInitials.get() >= 2, "second client retransmitted its Initial");
                        assertEquals(0, incoming.get());
                    } else {
                        second.connect();
                        assertPing(connected);
                        assertEquals(length, secondTrace.sourceId.get(2, TimeUnit.SECONDS).length);
                        assertFalse(Arrays.equals(firstTrace.sourceId.get(), secondTrace.sourceId.get()));
                    }
                    active.ping(2000).get(3, TimeUnit.SECONDS);
                    assertTrue(connected.isEmpty());
                } finally {
                    second.close();
                }
            } finally {
                first.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class CidTrace extends NullLogger {
        private final CompletableFuture<byte[]> sourceId     = new CompletableFuture<>();
        private final AtomicInteger             sentInitials = new AtomicInteger();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof InitialPacket initial) {
                sourceId.complete(initial.getSourceConnectionId());
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof InitialPacket) {
                    sentInitials.incrementAndGet();
                }
            }
        }
    }

    private static QuicClientConnection connect(int port, QuicVersion version, int expectedLength) throws Exception {
        var log = new CidTrace();
        var peer = KwikEndpoints.client(port, version).logger(log).build();
        try {
            peer.connect();
            assertEquals(version, peer.getQuicVersion());
            assertEquals(expectedLength, log.sourceId.get(2, TimeUnit.SECONDS).length);
            return peer;
        } catch (Exception | AssertionError failure) {
            peer.close();
            throw failure;
        }
    }

    private static QuicChannel assertPing(LinkedBlockingQueue<QuicChannel> connected) throws Exception {
        var channel = connected.poll(5, TimeUnit.SECONDS);
        assertNotNull(channel);
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        return channel;
    }
}
