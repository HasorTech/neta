/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicCleanupPeerSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdInfo;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikExpiredRouteInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,1,false", "V2,1,false", "V1,2,false", "V2,2,false", "V1,3,false", "V2,3,false", "V1,8,false", "V2,8,false", "V1,15,false", "V2,15,false", "V1,16,false", "V2,16,false", "V1,20,false", "V2,20,false", "V1,8,true", "V2,8,true" })
    void expiredRouteRespondsWithAdvertisedReset(QuicVersion version, int length, boolean blockWriter) throws Exception {
        checkRoutes(version, length, blockWriter, false);
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void reusedCidAdvertisesFreshReset(QuicVersion version) throws Exception {
        checkRoutes(version, 3, false, true);
    }

    private void checkRoutes(QuicVersion version, int length, boolean blockWriter, boolean reuse) throws Exception {
        var manager = new NetManager();
        var accepted = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true).setConnectionIdLength(length);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, accepted::add);
            ConnectionIdInfo previous = null;
            for (int i = 0; i < (reuse ? 2 : 1); i++) {
                if (reuse)
                    QuicCleanupPeerSupport.advanceToLastConnectionId(listener);
                var id = checkConnection(listener.getListenPort(), version, length, accepted, blockWriter);
                if (previous != null) {
                    assertArrayEquals(previous.getConnectionId(), id.getConnectionId());
                    assertFalse(Arrays.equals(previous.getStatelessResetToken(), id.getStatelessResetToken()));
                }
                previous = id;
            }
        } finally {
            manager.shutdown();
        }
    }

    private ConnectionIdInfo checkConnection(int port, QuicVersion version, int length, LinkedBlockingQueue<QuicChannel> accepted, boolean blockWriter) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", port);
        try (var socket = new LateSocket()) {
            var serverKeys = new CompletableFuture<Aes128Gcm>();
            var clientKeys = new CompletableFuture<Aes128Gcm>();
            var logger = new NullLogger() {
                @Override
                public void secret(String label, byte[] secret) {
                    if (label.equals("ClientApplicationTrafficSecret: ")) {
                        clientKeys.complete(new Aes128Gcm(Version.of(version), Role.Client, false, secret, null, new NullLogger()));
                    } else if (label.equals("ServerApplicationTrafficSecret: ")) {
                        serverKeys.complete(new Aes128Gcm(Version.of(version), Role.Server, false, secret, null, new NullLogger()));
                    }
                }
            };
            var client = (QuicClientConnectionImpl) KwikEndpoints.client(port, version).logger(logger).socketFactory(dst -> socket).build();
            try {
                client.connect();
                var channel = accepted.poll(4, TimeUnit.SECONDS);
                assertNotNull(channel);
                byte[] token = QuicKwikDrainingInteropTest.rotateCid(client);
                var id = client.getDestinationConnectionIds().get(1);
                assertArrayEquals(token, id.getStatelessResetToken());
                assertEquals(length, id.getConnectionId().length);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var read = serverKeys.get(3, TimeUnit.SECONDS);
                var own = clientKeys.get(3, TimeUnit.SECONDS);
                var small = new ShortHeaderPacket(Version.of(version), id.getConnectionId(), new PingFrame());
                var large = new ShortHeaderPacket(Version.of(version), id.getConnectionId(), List.of(new PingFrame(), new Padding(300)));
                // The saved packets are sent only after close, outside the live client's short packet sequence.
                small.setPacketNumber(1024);
                large.setPacketNumber(1025);
                var shortWire = small.generatePacketBytes(own);
                var longWire = large.generatePacketBytes(own);
                assertTrue(shortWire.length > 21 && shortWire.length <= 43);
                assertTrue(longWire.length > 43);
                var entered = new CompletableFuture<Void>();
                var release = new CompletableFuture<Void>();
                if (blockWriter) {
                    QuicCleanupPeerSupport.onWriterCleanup(channel, () -> {
                        entered.complete(null);
                        release.join();
                    });
                }
                socket.observe = true;
                var closing = CompletableFuture.supplyAsync(() -> channel.closeWithError(0, "complete"));
                try {
                    if (blockWriter)
                        entered.get(3, TimeUnit.SECONDS);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                    while (true) {
                        var data = socket.poll(deadline);
                        var packet = new ShortHeaderPacket(Version.of(version));
                        packet.parse(ByteBuffer.wrap(data), read, 0, new NullLogger(), client.getSourceConnectionId().length);
                        if (packet.getFrames().stream().anyMatch(frame -> frame instanceof ConnectionCloseFrame close && close.getErrorCode() == 0 && close.getReasonPhrase().equals("complete")))
                            break;
                    }
                    assertReset(shortWire, address, token, deadline);
                    assertReset(longWire, address, token, deadline);
                } finally {
                    release.complete(null);
                    closing.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
                }
                return id;
            } finally {
                socket.close();
                client.close();
            }
        }
    }

    private static final class LateSocket extends DatagramSocket {
        final    LinkedBlockingQueue<byte[]> replies = new LinkedBlockingQueue<>();
        volatile boolean                     observe;

        LateSocket() throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            int capacity = packet.getLength();
            do {
                packet.setLength(capacity);
                super.receive(packet);
                if (!observe)
                    return;
                replies.add(Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength()));
            } while (true);
        }

        byte[] poll(long deadline) throws InterruptedException {
            byte[] data = replies.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            assertNotNull(data, "no authenticated close before deadline");
            return data;
        }
    }

    private static void assertReset(byte[] trigger, InetSocketAddress address, byte[] token, long deadline) throws Exception {
        // A reset identifies its CID, not the packet that triggered it. Give each probe size its
        // own return port so a reset elicited by a live Kwik retransmission cannot satisfy it.
        try (var probe = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            probe.connect(address);
            var reply = new DatagramPacket(new byte[2048], 2048);
            while (System.nanoTime() < deadline) {
                probe.send(new DatagramPacket(trigger, trigger.length));
                probe.setSoTimeout((int) Math.max(1, Math.min(100, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()))));
                try {
                    reply.setLength(reply.getData().length);
                    probe.receive(reply);
                } catch (java.net.SocketTimeoutException pending) {
                    continue;
                }
                int length = reply.getLength();
                if (length < 16 || !Arrays.equals(reply.getData(), length - 16, length, token, 0, token.length))
                    continue;
                assertEquals(1, (reply.getData()[0] & 255) >>> 6);
                assertTrue(length >= 21 && length < trigger.length);
                if (trigger.length <= 43)
                    assertEquals(trigger.length - 1, length);
                return;
            }
        }
        fail("expired CID did not produce its advertised reset for " + trigger.length + " bytes");
    }
}
