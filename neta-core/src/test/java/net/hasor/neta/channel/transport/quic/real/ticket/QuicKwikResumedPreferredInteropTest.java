/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.path.KwikPreferredCid;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.cid.ConnectionIdInfo;
import tech.kwik.core.impl.TransportParameters.PreferredAddress;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class QuicKwikResumedPreferredInteropTest {
    private static final String TEXT = "version-ticket";

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void resumedClientUsesOnlyTheCurrentPreferredAddress(QuicVersion version, boolean changed) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        var trace = new KwikServerTicketTrace();
        var handshakes = new AtomicInteger();
        var ids = new ConcurrentHashMap<ServerConnectionImpl, ConnectionIdInfo>();
        try (var peerSocket = bind(); var relay = new Relay(peerSocket.getLocalSocketAddress()); var server = KwikTransportPeer.open(peerSocket, version, (handler, parameters) -> {
            int index = handshakes.getAndIncrement();
            if (index == 0 || changed) {
                var connection = (ServerConnectionImpl) handler;
                var path = index == 0 ? relay.first : relay.second;
                var cid = KwikPreferredCid.reserve(connection.getConnectionIdManager());
                var address = new PreferredAddress();
                address.setIp4(path.getLocalAddress());
                address.setIp4Port(path.getLocalPort());
                address.setConnectionId(ByteBuffer.wrap(cid.getConnectionId()), cid.getConnectionId().length);
                byte[] token = new byte[16];
                new SecureRandom().nextBytes(token);
                address.setStatelessResetToken(ByteBuffer.wrap(token), token.length);
                parameters.setPreferredAddress(address);
                ids.put(connection, cid);
            }
        }, trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> {
                assertEquals(version, peer.getQuicVersion());
                var connection = (ServerConnectionImpl) peer;
                var cid = ids.remove(connection);
                if (cid != null) {
                    server.registerIssuedConnectionId(connection, cid.getConnectionId());
                }
                return new ApplicationProtocolConnection() {
                    @Override
                    public void acceptPeerInitiatedStream(QuicStream stream) {
                        try {
                            var request = stream.getInputStream().readNBytes(TEXT.length() + 1);
                            stream.getOutputStream().write(request);
                            stream.getOutputStream().flush();
                        } catch (IOException failure) {
                            relay.failure.completeExceptionally(failure);
                        }
                    }
                };
            });
            server.start();
            var original = (InetSocketAddress) relay.original.getLocalSocketAddress();
            var first = exchange(manager, settings, original, relay.first.getLocalSocketAddress());
            try {
                trace.verify(false, false, false);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                while (QuicTlsTestSupport.clientTicketCount(settings, original.getPort()) == 0 && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(QuicTlsTestSupport.clientTicketCount(settings, original.getPort()) > 0);
                trace.reset();
                var resumed = exchange(manager, settings, original, changed ? relay.second.getLocalSocketAddress() : original);
                try {
                    trace.verify(true, true, false);
                    int firstLocal = ((InetSocketAddress) first.getLocalAddr()).getPort();
                    int secondLocal = ((InetSocketAddress) resumed.getLocalAddr()).getPort();
                    assertNotEquals(firstLocal, secondLocal);
                    assertTrue(relay.firstClients.contains(firstLocal));
                    assertFalse(relay.firstClients.contains(secondLocal));
                    if (changed) {
                        assertTrue(relay.secondClients.contains(secondLocal));
                    } else {
                        assertFalse(relay.secondClients.contains(secondLocal));
                    }
                    relay.failure.getNow(null);
                } finally {
                    resumed.close().get(4, TimeUnit.SECONDS);
                }
            } finally {
                first.close().get(4, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static QuicChannel exchange(NetManager manager, QuicSoConfig settings, InetSocketAddress original, SocketAddress expected) throws Exception {
        var reply = new CompletableFuture<String>();
        var channel = (QuicChannel) manager.connectAsync(original, ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> reply.complete((String) event.getData()));
            }
        }, settings).get(6, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (!expected.equals(channel.getRemoteAddr()) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(expected, channel.getRemoteAddr());
        channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS).sendData(TEXT + "\n").get(3, TimeUnit.SECONDS);
        assertEquals(TEXT, reply.get(3, TimeUnit.SECONDS));
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        return channel;
    }

    private static DatagramSocket bind() throws IOException {
        return new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
    }

    private static final class Relay implements AutoCloseable {
        final         DatagramSocket            original      = bind();
        final         DatagramSocket            first         = bind();
        final         DatagramSocket            second        = bind();
        final         Set<Integer>              firstClients  = ConcurrentHashMap.newKeySet();
        final         Set<Integer>              secondClients = ConcurrentHashMap.newKeySet();
        final         CompletableFuture<Void>   failure       = new CompletableFuture<>();
        private final SocketAddress             peer;
        private final Map<SocketAddress, Route> routes        = new HashMap<>();
        private final ExecutorService           workers       = Executors.newCachedThreadPool();

        Relay(SocketAddress peer) throws IOException {
            this.peer = peer;
            workers.execute(() -> receive(original, null));
            workers.execute(() -> receive(first, firstClients));
            workers.execute(() -> receive(second, secondClients));
        }

        private void receive(DatagramSocket path, Set<Integer> observed) {
            var packet = new DatagramPacket(new byte[2048], 2048);
            try {
                while (!path.isClosed()) {
                    packet.setLength(packet.getData().length);
                    path.receive(packet);
                    var client = packet.getSocketAddress();
                    if (observed != null) {
                        observed.add(packet.getPort());
                    }
                    Route route;
                    synchronized (routes) {
                        if (original.isClosed()) {
                            return;
                        }
                        route = routes.get(client);
                        if (route == null) {
                            if (path != original) {
                                continue;
                            }
                            route = new Route(client);
                            routes.put(client, route);
                            workers.execute(route::sendReplies);
                        }
                    }
                    if (path != original) {
                        route.path = path;
                    }
                    packet.setSocketAddress(peer);
                    route.bridge.send(packet);
                }
            } catch (IOException error) {
                if (!path.isClosed()) {
                    failure.completeExceptionally(error);
                }
            }
        }

        private final class Route {
            final    DatagramSocket bridge = bind();
            final    SocketAddress  client;
            volatile DatagramSocket path   = original;

            Route(SocketAddress client) throws IOException {
                this.client = client;
            }

            void sendReplies() {
                var packet = new DatagramPacket(new byte[2048], 2048);
                try {
                    while (!bridge.isClosed()) {
                        packet.setLength(packet.getData().length);
                        bridge.receive(packet);
                        packet.setSocketAddress(client);
                        path.send(packet);
                    }
                } catch (IOException error) {
                    if (!bridge.isClosed() && !original.isClosed()) {
                        failure.completeExceptionally(error);
                    }
                }
            }
        }

        @Override
        public void close() {
            original.close();
            first.close();
            second.close();
            synchronized (routes) {
                routes.values().forEach(route -> route.bridge.close());
            }
            workers.shutdownNow();
        }
    }
}
