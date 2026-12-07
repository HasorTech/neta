/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicCleanupPeerSupport;
import net.hasor.neta.channel.transport.quic.QuicUnauthenticatedInputTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.impl.Version;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikInitialAdmissionInteropTest {
    @ParameterizedTest
    @EnumSource(QuicVersion.class)
    void silentInitialPeerExpiresAfterProbeFloorDespiteRetransmission(QuicVersion version) throws Exception {
        var manager = new NetManager();
        try (var gate = new InitialGate(version); var server = KwikEndpoints.server(gate, version)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> new ApplicationProtocolConnection() {
            });
            server.start();
            var settings = KwikEndpoints.config(version, false).setTpMaxIdleTimeout(50);
            long start = System.nanoTime();
            var connecting = manager.connectAsync(gate.getLocalSocketAddress(), ctx -> {
            }, settings);
            var failure = assertThrows(ExecutionException.class, () -> connecting.get(7, TimeUnit.SECONDS));
            assertInstanceOf(SocketTimeoutException.class, failure.getCause());
            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsed >= 2997, "elapsed ms " + elapsed);
            assertTrue(gate.initials.get() >= 2, "the peer must have received a retransmission");

            gate.silent = false;
            var usable = (QuicChannel) manager.connectAsync(gate.getLocalSocketAddress(), ctx -> {
            }, KwikEndpoints.config(version, false)).get(5, TimeUnit.SECONDS);
            usable.ping(3000).get(4, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(QuicVersion.class)
    void invalidInitialFloodDoesNotOccupyHandshakeRoutes(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, true);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, connected::complete);
            var address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            var wireVersion = version == QuicVersion.V1 ? net.hasor.neta.channel.transport.quic.QuicVersion.V1 : net.hasor.neta.channel.transport.quic.QuicVersion.V2;
            try (var sender = DatagramChannel.open()) {
                sender.bind(new InetSocketAddress("127.0.0.1", 0));
                for (int index = 0; index < 320; index++) {
                    byte[] dcid = ByteBuffer.allocate(Long.BYTES).putLong(index + 1L).array();
                    byte[] packet = QuicUnauthenticatedInputTestSupport.badInitial(wireVersion, dcid);
                    assertEquals(packet.length, sender.send(ByteBuffer.wrap(packet), address));
                    Thread.sleep(1);
                }
            }
            Thread.sleep(100);
            QuicCleanupPeerSupport.assertNoAdmissionRoutes(listener);
            var peer = KwikEndpoints.client(listener.getListenPort(), version).build();
            try {
                peer.connect();
                connected.get(5, TimeUnit.SECONDS).ping(3000).get(4, TimeUnit.SECONDS);
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class InitialGate extends DatagramSocket {
        final         AtomicInteger initials = new AtomicInteger();
        volatile      boolean       silent   = true;
        private final int           version;
        private final int           initialType;

        InitialGate(QuicVersion version) throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = Version.of(version).getId();
            this.initialType = version == QuicVersion.V2 ? 0xd0 : 0xc0;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                datagram.setLength(capacity);
                super.receive(datagram);
                if (!silent)
                    return;
                if (datagram.getLength() < 1200)
                    continue;
                var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
                if ((header.get() & 0xf0) == initialType && header.getInt() == version)
                    initials.incrementAndGet();
            }
        }
    }
}
