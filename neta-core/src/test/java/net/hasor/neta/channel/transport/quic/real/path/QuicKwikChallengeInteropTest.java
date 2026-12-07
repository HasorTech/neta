/* Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0. */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.PathChallengeFrame;
import tech.kwik.core.frame.PathResponseFrame;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikChallengeInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false", "V1,true,true", "V2,true,true", "V1,false,true", "V2,false,true" })
    void explicitChallengeOnValidatedPath(QuicVersion version, boolean netaServer, boolean loseFirst) throws Exception {
        var manager = new NetManager();
        var established = new CompletableFuture<QuicChannel>();
        var config = KwikEndpoints.config(version, netaServer);
        var logger = new ChallengeLog(version, netaServer ? Role.Server : Role.Client);
        try (var socket = new ChallengeSocket(logger)) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    }, config);
                    KwikEndpoints.onConnection(listener, established::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).connectionIdLength(8).socketFactory(dest -> socket).logger(logger).build();
                    client.connect();
                    channel = established.get(5, TimeUnit.SECONDS);
                } else {
                    server = KwikEndpoints.server(socket, version, logger);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, conn) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, config).get(5, TimeUnit.SECONDS);
                }
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                byte[] first;
                if (loseFirst) {
                    socket.dropChallenge = true;
                    assertSame(channel, channel.pathChallenge().get(2, TimeUnit.SECONDS));
                    first = socket.dropped.get(2, TimeUnit.SECONDS);
                    assertNull(logger.challenges.poll(1500, TimeUnit.MILLISECONDS), "unexpected retransmission");
                    assertTrue(logger.responses.isEmpty());
                } else {
                    first = exchange(channel, logger);
                }
                byte[] second = exchange(channel, logger);
                assertFalse(Arrays.equals(first, second), "challenge bytes reused");
                try {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException failure) {
                    throw new AssertionError("PING after PATH_RESPONSE on " + channel.getLocalAddr() + " to " + channel.getRemoteAddr() + ", Kwik application packets: " + logger.history, failure);
                }
                if (loseFirst) {
                    assertNull(logger.challenges.poll(1600, TimeUnit.MILLISECONDS), "lost challenge replayed after next challenge");
                }
                assertTrue(logger.challenges.isEmpty());
                assertTrue(logger.responses.isEmpty());
            } finally {
                if (client != null)
                    client.close();
                if (server != null)
                    server.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static byte[] exchange(QuicChannel channel, ChallengeLog log) throws Exception {
        assertSame(channel, channel.pathChallenge().get(2, TimeUnit.SECONDS));
        byte[] token = log.challenges.poll(2, TimeUnit.SECONDS);
        assertNotNull(token);
        assertEquals(8, token.length);
        assertArrayEquals(token, log.responses.poll(2, TimeUnit.SECONDS));
        return token;
    }

    private static class ChallengeLog extends NullLogger {
        final    Version                 version;
        final    Role                    sender;
        final    java.util.Queue<String> history    = new java.util.concurrent.ConcurrentLinkedQueue<>();
        volatile Aes128Gcm               inbound;
        volatile long                    largest;
        final    BlockingQueue<byte[]>   challenges = new LinkedBlockingQueue<>();
        final    BlockingQueue<byte[]>   responses  = new LinkedBlockingQueue<>();

        ChallengeLog(QuicVersion version, Role sender) {
            this.version = Version.of(version);
            this.sender = sender;
        }

        @Override
        public void secret(String label, byte[] value) {
            if (label.equals(sender.name() + "ApplicationTrafficSecret: ")) {
                inbound = new Aes128Gcm(version, sender, false, value, null, new NullLogger());
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket) {
                history.add(time + " received " + packet.getPacketNumber() + " " + packet.getFrames());
                largest = Math.max(largest, packet.getPacketNumber());
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathChallengeFrame challenge)
                        challenges.add(challenge.getData());
                }
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket)
                    history.add(time + " sent " + packet.getPacketNumber() + " " + packet.getFrames());
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathResponseFrame response)
                        responses.add(response.getData());
                }
            }
        }
    }

    private static class ChallengeSocket extends DatagramSocket {
        final    ChallengeLog              log;
        final    CompletableFuture<byte[]> dropped = new CompletableFuture<>();
        volatile boolean                   dropChallenge;

        ChallengeSocket(ChallengeLog log) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.log = log;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            for (; ; ) {
                datagram.setLength(capacity);
                super.receive(datagram);
                int offset = datagram.getOffset();
                if (!dropChallenge || (datagram.getData()[offset] & 0x80) != 0)
                    return;
                // Parse a private copy so removing header protection cannot change a delivered datagram.
                var packet = new ShortHeaderPacket(log.version);
                try {
                    byte[] copy = Arrays.copyOfRange(datagram.getData(), offset, offset + datagram.getLength());
                    packet.parse(ByteBuffer.wrap(copy), log.inbound, log.largest, new NullLogger(), 8);
                } catch (Exception failure) {
                    dropped.completeExceptionally(failure);
                    return;
                }
                var challenge = packet.getFrames().stream().filter(PathChallengeFrame.class::isInstance).map(PathChallengeFrame.class::cast).findFirst();
                if (challenge.isEmpty())
                    return;
                dropChallenge = false;
                dropped.complete(challenge.get().getData());
            }
        }
    }
}
