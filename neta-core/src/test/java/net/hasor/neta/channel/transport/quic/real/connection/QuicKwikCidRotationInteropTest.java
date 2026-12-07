/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.real.*;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.channel.transport.quic.real.path.KwikPreferredCid;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.extension.Extension;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdManager;
import tech.kwik.core.cid.ConnectionIdStatus;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters.PreferredAddress;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.KwikFixtureServer;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import tech.kwik.core.tls.QuicTransportParametersExtension;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikCidRotationInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void shortestResetUsesTokenFromHandshake(QuicVersion version, boolean emptyCid) throws Exception {
        byte[] token = new byte[16];
        new java.security.SecureRandom().nextBytes(token);
        var manager = new NetManager();
        var trace = new KwikApplicationPacketTrace();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = emptyCid ? KwikTransportPeer.openSingleCidlessConnection(socket, version, tp -> tp.setStatelessResetToken(token), trace) : KwikTransportPeer.open(socket, version, tp -> tp.setStatelessResetToken(token), trace)) {
            var ready = new CompletableFuture<QuicConnectionImpl>();
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                ready.complete((QuicConnectionImpl) connection);
                return new ApplicationProtocolConnection() {
                };
            });
            server.start();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
            }, KwikEndpoints.config(version, false)).get(5, TimeUnit.SECONDS);
            var peer = ready.get(3, TimeUnit.SECONDS);
            trace.sendAndAwaitAck(peer, new PingFrame());
            assertEquals(emptyCid, peer.getConnectionIdManager().getInitialConnectionId().length == 0);
            var closed = new CompletableFuture<Void>();
            channel.onClose(c -> closed.complete(null));
            byte[] reset = ByteBuffer.allocate(21).put((byte) 0x40).putInt(0).put(token).array();
            socket.send(new DatagramPacket(reset, reset.length, channel.getLocalAddr()));
            closed.get(3, TimeUnit.SECONDS);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,false,false", "V2,false,false", "V1,true,true", "V2,true,true", "V1,false,true", "V2,false,true" })
    void successiveNetaCidsCarryAcknowledgedPings(QuicVersion version, boolean netaServer, boolean omitLimit) throws Exception {
        exchange(version, netaServer, omitLimit, Exchange.ROTATE);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void retiresInitialCidUsingAnotherDestination(QuicVersion version, boolean netaServer) throws Exception {
        exchange(version, netaServer, false, Exchange.RETIRE_INITIAL);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,SHORT", "V2,true,SHORT", "V1,false,SHORT", "V2,false,SHORT", "V1,true,LONG", "V2,true,LONG", "V1,false,LONG", "V2,false,LONG" })
    void recognizesOnlyUsedResetToken(QuicVersion version, boolean netaServer, Exchange reset) throws Exception {
        exchange(version, netaServer, false, reset);
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void sharedUdpPortDrainsOnlyTheResetTokenOwner(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var accepted = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, true);
        var loopback = new InetSocketAddress("127.0.0.1", 0);
        try (var relay = new DatagramSocket(loopback)) {
            var listener = manager.bind(loopback, ctx -> {
            }, settings);
            KwikEndpoints.onConnection(listener, accepted::add);
            var server = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            var clients = new CopyOnWriteArrayList<QuicClientConnection>();
            var routes = new java.util.concurrent.ConcurrentHashMap<QuicClientConnection, InetSocketAddress>();
            var forwarding = CompletableFuture.runAsync(() -> {
                byte[] bytes = new byte[65535];
                var packet = new DatagramPacket(bytes, bytes.length);
                try {
                    while (!relay.isClosed()) {
                        packet.setLength(bytes.length);
                        relay.receive(packet);
                        if (server.equals(packet.getSocketAddress())) {
                            int offset = (bytes[0] & 0x80) == 0 ? 1 : 6;
                            int width = offset == 1 ? 8 : Byte.toUnsignedInt(bytes[5]);
                            var cid = Arrays.copyOfRange(bytes, offset, offset + width);
                            var owner = clients.stream().filter(client -> ((QuicConnectionImpl) client).getConnectionIdManager().getAllConnectionIds().values().stream().anyMatch(info -> Arrays.equals(cid, info.getConnectionId()))).findFirst();
                            if (owner.isEmpty())
                                continue;
                            packet.setSocketAddress(routes.get(owner.get()));
                        } else {
                            packet.setSocketAddress(server);
                        }
                        relay.send(packet);
                    }
                } catch (IOException e) {
                    if (!relay.isClosed())
                        throw new java.io.UncheckedIOException(e);
                }
            });
            try {
                var channels = new java.util.ArrayList<QuicChannel>();
                var traces = new java.util.ArrayList<CidTrace>();
                for (int i = 0; i < 2; i++) {
                    var trace = new CidTrace();
                    var clientSocket = new DatagramSocket(loopback);
                    var client = KwikEndpoints.client(relay.getLocalPort(), version).connectionIdLength(8).socketFactory(dst -> clientSocket).logger(trace).build();
                    routes.put(client, (InetSocketAddress) clientSocket.getLocalSocketAddress());
                    clients.add(client);
                    trace.clientIds = ((QuicConnectionImpl) client).getConnectionIdManager();
                    client.connect();
                    var channel = accepted.poll(3, TimeUnit.SECONDS);
                    assertNotNull(channel);
                    assertEquals(relay.getLocalSocketAddress(), channel.getRemoteAddr());
                    trace.retireInitial((QuicConnectionImpl) client);
                    trace.sendAndAwaitAck((QuicConnectionImpl) client, new PingFrame());
                    traces.add(trace);
                    channels.add(channel);
                }
                var closed = new CompletableFuture<Void>();
                channels.get(0).onClose(ignored -> closed.complete(null));
                var token = traces.get(0).announcedToken();
                var sibling = (QuicConnectionImpl) clients.get(1);
                var destination = sibling.getConnectionIdManager().getInitialPeerConnectionId();
                byte[] nonce = new byte[16];
                new java.security.SecureRandom().nextBytes(nonce);
                byte[] reset = ByteBuffer.allocate(1 + destination.length + nonce.length + token.length).put((byte) 0x40).put(destination).put(nonce).put(token).array();
                relay.send(new DatagramPacket(reset, reset.length, server));
                closed.get(3, TimeUnit.SECONDS);
                assertFalse(channels.get(1).isClose());
                traces.get(1).sendAndAwaitAck(sibling, new PingFrame());
            } finally {
                clients.forEach(QuicClientConnection::close);
                relay.close();
                forwarding.get(3, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,FULL", "V2,true,FULL", "V1,false,FULL", "V2,false,FULL", "V1,true,OVER", "V2,true,OVER", "V1,false,OVER", "V2,false,OVER" })
    void unacknowledgedRetirementLimit(QuicVersion version, boolean netaServer, Exchange boundary) throws Exception {
        exchange(version, netaServer, false, boundary);
    }

    private enum Exchange {
        ROTATE,
        RETIRE_INITIAL,
        SHORT,
        LONG,
        FULL,
        OVER
    }

    private void exchange(QuicVersion version, boolean netaServer, boolean omitLimit, Exchange scenario) throws Exception {
        boolean retireInitial = scenario != Exchange.ROTATE;
        var manager = new NetManager();
        var gate = scenario == Exchange.FULL || scenario == Exchange.OVER ? new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client) : null;
        var trace = new CidTrace(gate);
        var ready = new CompletableFuture<QuicChannel>();
        var config = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        try (var socket = new KwikFeedbackSocket(gate); var preferred = scenario == Exchange.RETIRE_INITIAL && !netaServer ? new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) : null) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnectionImpl peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), config);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    if (omitLimit)
                        KwikTransportPeer.configureClientHelloExtensions(client, extensions -> extensions.replaceAll(extension -> extension instanceof QuicTransportParametersExtension tp ? omitActiveCidLimit(tp) : extension));
                    if (retireInitial)
                        trace.clientIds = ((QuicConnectionImpl) client).getConnectionIdManager();
                    client.connect();
                    channel = ready.get(3, TimeUnit.SECONDS);
                    peer = (QuicConnectionImpl) client;
                } else {
                    if (preferred != null) {
                        server = preferredServer(socket, preferred, version, trace);
                    } else if (retireInitial) {
                        server = KwikTransportPeer.open(socket, version, (handler, tp) -> {
                            ((ServerConnectionImpl) handler).getConnectionIdManager().registerPeerCidLimit(1);
                            trace.initialToken = new byte[16];
                            new java.security.SecureRandom().nextBytes(trace.initialToken);
                            tp.setStatelessResetToken(trace.initialToken);
                        }, trace);
                    } else if (omitLimit) {
                        server = KwikTransportPeer.openWithTransportEncoding(socket, version, this::omitActiveCidLimit, trace);
                    } else {
                        server = KwikEndpoints.server(socket, version, trace);
                    }
                    var accepted = new CompletableFuture<QuicConnectionImpl>();
                    var listener = server;
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                        var kwik = (ServerConnectionImpl) connection;
                        if (preferred != null) {
                            var cid = kwik.getConnectionIdManager().getAllConnectionIds().get(1);
                            ((KwikFixtureServer) listener).registerIssuedConnectionId(kwik, cid.getConnectionId());
                        }
                        accepted.complete(kwik);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), KwikStreamExchange.echo(), config).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(3, TimeUnit.SECONDS);
                }
                if (scenario == Exchange.FULL || scenario == Exchange.OVER) {
                    if (netaServer)
                        trace.confirmation.get(3, TimeUnit.SECONDS);
                    KwikRetirementBudget.verify(peer, (KwikFixtureServer) server, Version.of(version), trace, gate, scenario == Exchange.OVER);
                    return;
                }
                if (retireInitial)
                    trace.retireInitial(peer);
                else
                    rotateTwice(peer, trace, omitLimit);
                var stream = peer.createStream(true);
                byte[] data = "rotated\n".getBytes(US_ASCII);
                stream.getOutputStream().write(data);
                stream.getOutputStream().flush();
                assertArrayEquals(data, stream.getInputStream().readNBytes(data.length));
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                if (retireInitial) {
                    assertEquals(ConnectionIdStatus.RETIRED, peer.getConnectionIdManager().getAllConnectionIds().get(0).getConnectionIdStatus());
                    if (scenario != Exchange.RETIRE_INITIAL)
                        verifyResetTokens(socket, channel, peer, trace, scenario);
                }
            } finally {
                if (client != null)
                    client.close();
                if (server != null)
                    KwikEndpoints.closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void verifyResetTokens(DatagramSocket socket, QuicChannel channel, QuicConnectionImpl peer, CidTrace trace, Exchange header) throws Exception {
        var ids = peer.getConnectionIdManager();
        if (!ids.getAllConnectionIds().containsKey(2)) {
            assertEquals(2, ids.sendNewConnectionId(0).getSequenceNumber());
        }
        trace.sendAndAwaitAck(peer, new PingFrame());
        trace.awaitSent(f -> f instanceof NewConnectionIdFrame cid && cid.getSequenceNr() == 2);
        var unused = trace.announcement(2);
        trace.sendAndAwaitAck(peer, unused);
        var closed = new CompletableFuture<Void>();
        channel.onClose(c -> closed.complete(null));
        var prefix = ByteBuffer.allocate(1 + ids.getInitialPeerConnectionId().length + 16).put((byte) 0x40).put(ids.getInitialPeerConnectionId()).put(new byte[16]).array();
        sendReset(socket, channel, prefix, unused.getStatelessResetToken());
        trace.sendAndAwaitAck(peer, new PingFrame());
        if (trace.initialToken != null) {
            sendReset(socket, channel, prefix, trace.initialToken);
            trace.sendAndAwaitAck(peer, new PingFrame());
        }
        prefix = new byte[27];
        new java.security.SecureRandom().nextBytes(prefix);
        prefix[0] = (byte) ((prefix[0] & 0x3f) | (header == Exchange.LONG ? 0xc0 : 0x40));
        sendReset(socket, channel, prefix, trace.announcedToken());
        closed.get(3, TimeUnit.SECONDS);
    }

    private static void sendReset(DatagramSocket socket, QuicChannel channel, byte[] prefix, byte[] token) throws IOException {
        byte[] reset = ByteBuffer.allocate(prefix.length + token.length).put(prefix).put(token).array();
        socket.send(new DatagramPacket(reset, reset.length, channel.getLocalAddr()));
    }

    private ServerConnector preferredServer(DatagramSocket socket, DatagramSocket preferred, QuicVersion version, CidTrace trace) throws Exception {
        return KwikTransportPeer.open(socket, version, (handler, tp) -> {
            var connection = (ServerConnectionImpl) handler;
            var cid = KwikPreferredCid.reserve(connection.getConnectionIdManager());
            var frame = new NewConnectionIdFrame(Version.of(version), 1, 1, cid.getConnectionId());
            var address = new PreferredAddress();
            address.setIp4(preferred.getLocalAddress());
            address.setIp4Port(preferred.getLocalPort());
            address.setConnectionId(ByteBuffer.wrap(cid.getConnectionId()), cid.getConnectionId().length);
            address.setStatelessResetToken(ByteBuffer.wrap(frame.getStatelessResetToken()), 16);
            tp.setPreferredAddress(address);
            trace.preferredFrame = frame;
        }, trace);
    }

    private void rotateTwice(QuicConnectionImpl peer, CidTrace trace, boolean omitLimit) throws Exception {
        var ids = peer.getConnectionIdManager();
        for (int sequence = 1; sequence <= 2; sequence++) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!ids.unusedPeerConnectionIdAvailable() && System.nanoTime() < deadline)
                Thread.sleep(5);
            assertTrue(ids.unusedPeerConnectionIdAvailable());
            if (omitLimit)
                assertEquals(2, ids.getActivePeerConnectionIds().size());
            var expected = ids.getAllPeerConnectionIds().get(sequence).getConnectionId();
            assertArrayEquals(expected, ids.nextPeerId());
            ids.retireConnectionId(sequence - 1);
            var ping = new PingFrame();
            trace.sendAndAwaitAck(peer, ping);
            synchronized (trace) {
                var sent = trace.sentPackets().stream().filter(p -> p.getFrames().stream().anyMatch(f -> f == ping)).findFirst().orElseThrow();
                assertArrayEquals(expected, sent.getDestinationConnectionId());
            }
        }
    }

    private static final class CidTrace extends KwikApplicationPacketTrace {
        CidTrace() {
            this(null);
        }

        CidTrace(KwikApplicationReceiveGate gate) {
            super(gate);
        }

        final    CompletableFuture<byte[]> retirementDestination = new CompletableFuture<>();
        final    CompletableFuture<Void>   confirmation          = new CompletableFuture<>();
        volatile NewConnectionIdFrame      preferredFrame;
        volatile byte[]                    initialToken;
        volatile ConnectionIdManager       clientIds;

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            super.received(time, datagram, packet);
            if (clientIds != null && packet.getFrames().stream().anyMatch(HandshakeDoneFrame.class::isInstance)) {
                // Queue sequence 1 explicitly with Retire Prior To = 1 after confirmation.
                clientIds.registerPeerCidLimit(1);
                confirmation.complete(null);
            }
            if (packet.getFrames().stream().anyMatch(f -> f instanceof RetireConnectionIdFrame retire && retire.getSequenceNr() == 0)) {
                retirementDestination.complete(packet.getDestinationConnectionId());
            }
        }

        synchronized byte[] announcedToken() {
            return announcement(1).getStatelessResetToken();
        }

        synchronized NewConnectionIdFrame announcement(int sequence) {
            return sentPackets().stream().flatMap(packet -> packet.getFrames().stream()).filter(NewConnectionIdFrame.class::isInstance).map(NewConnectionIdFrame.class::cast).filter(cid -> cid.getSequenceNr() == sequence).findFirst().orElseThrow();
        }

        void retireInitial(QuicConnectionImpl peer) throws Exception {
            assertFalse(retirementDestination.isDone());
            if (preferredFrame != null) {
                sendAndAwaitAck(peer, preferredFrame);
            } else {
                if (clientIds != null)
                    confirmation.get(3, TimeUnit.SECONDS);
                var first = peer.getConnectionIdManager().sendNewConnectionId(1);
                assertEquals(1, first.getSequenceNumber());
                sendAndAwaitAck(peer, new PingFrame());
                awaitSent(f -> f instanceof NewConnectionIdFrame cid && cid.getSequenceNr() == 1 && cid.getRetirePriorTo() == 1);
                long announcement;
                synchronized (this) {
                    announcement = sentPackets().stream().filter(p -> p.getFrames().stream().anyMatch(f -> f instanceof NewConnectionIdFrame cid && cid.getSequenceNr() == 1 && cid.getRetirePriorTo() == 1)).findFirst().orElseThrow().getPacketNumber();
                }
                awaitReceived(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(announcement)));
            }
            byte[] destination = retirementDestination.get(3, TimeUnit.SECONDS);
            var ids = peer.getConnectionIdManager();
            assertFalse(Arrays.equals(ids.getInitialConnectionId(), destination));
            assertTrue(ids.getAllConnectionIds().values().stream().anyMatch(cid -> cid.getSequenceNumber() > 0 && Arrays.equals(cid.getConnectionId(), destination)));
        }
    }

    private Extension omitActiveCidLimit(QuicTransportParametersExtension transport) {
        var omitted = KwikTransportPeer.replaceTransportParameters(transport, id -> id == 0x0e, new byte[0]);
        assertTrue(omitted.getBytes().length < transport.getBytes().length);
        return omitted;
    }
}
