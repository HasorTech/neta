/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.MaxDataFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.HandshakePacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnectionConfig;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikCoalescedCidInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void coalescedPacketUsesFirstDestinationCid(boolean netaServer, QuicVersion version) throws Exception {
        var manager = new NetManager();
        var ready = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        try (var socket = new CoalescingSocket()) {
            var trace = new Trace(socket);
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnectionImpl peer;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), settings);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).defaultStreamReceiveBufferSize(100_000L).connectionIdLength(20).logger(trace).socketFactory(dst -> socket).build();
                    client.connect();
                    peer = (QuicConnectionImpl) client;
                } else {
                    var accepted = new CompletableFuture<QuicConnectionImpl>();
                    server = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(ServerConnectionConfig.builder().maxConnectionBufferSize(1_000_000).maxBidirectionalStreamBufferSize(100_000).maxUnidirectionalStreamBufferSize(100_000).connectionIdLength(20).retryRequired(false).maxOpenPeerInitiatedBidirectionalStreams(10).build()).build();
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                        accepted.complete((QuicConnectionImpl) connection);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    ready.complete((QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), KwikStreamExchange.echo(), settings).get(5, TimeUnit.SECONDS));
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                ready.get(5, TimeUnit.SECONDS).ping(3000).get(4, TimeUnit.SECONDS);
                var handshake = trace.handshake;
                assertNotNull(handshake);
                int offset = 6 + Byte.toUnsignedInt(handshake[5]);
                assertEquals(20, handshake[offset]);
                byte[] extended = ByteBuffer.allocate(handshake.length + 1).put(handshake, 0, offset).put((byte) 21).put((byte) 0).put(handshake, offset + 1, handshake.length - offset - 1).array();
                byte[] cid = Arrays.copyOfRange(handshake, 6, offset);
                var different = cid.clone();
                different[0] ^= 1;
                long rejected = trace.probe(peer, emptyHandshake(version, different), new PingFrame(), cid);
                long matched = trace.probe(peer, emptyHandshake(version, cid), new WideCreditPing(), cid);
                long delayed = trace.probe(peer, handshake, new PingFrame(), cid);
                long oversized = trace.probe(peer, extended, new PingFrame(), cid);
                for (long number : new long[] { matched, delayed, oversized }) {
                    trace.awaitReceived(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(number)));
                }
                var stream = peer.createStream(true);
                byte[] request = "cid-check\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                stream.getOutputStream().write(request);
                stream.getOutputStream().flush();
                assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                assertTrue(trace.acks.stream().noneMatch(ack -> ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(rejected))));
            } finally {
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

    private static byte[] emptyHandshake(QuicVersion version, byte[] destination) {
        return ByteBuffer.allocate(8 + destination.length).put((byte) (version == QuicVersion.V1 ? 0xa0 : 0xb0)).putInt(Version.of(version).getId()).put((byte) destination.length).put(destination).putShort((short) 0).array();
    }

    private static final class WideCreditPing extends MaxDataFrame {
        @Override
        public int getFrameLength() {
            return 10;
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            buffer.put((byte) 0x10).putLong((3L << 62) | 1_000_000L).put((byte) 1);
        }
    }

    private static final class CoalescingSocket extends KwikDeferredDatagramSocket {
        CoalescingSocket() throws IOException {
            super(true);
        }

        DatagramPacket takeDeferred() {
            return take();
        }

        void sendPrepared(DatagramPacket packet) throws IOException {
            forward(packet);
        }
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        final    CoalescingSocket        socket;
        final    List<AckFrame>          acks = new java.util.concurrent.CopyOnWriteArrayList<>();
        volatile byte[]                  handshake;
        private  QuicFrame               pending;
        private  byte[]                  prefix;
        private  byte[]                  expectedCid;
        private  CompletableFuture<Long> forwarded;

        Trace(CoalescingSocket socket) {
            this.socket = socket;
        }

        long probe(QuicConnectionImpl peer, byte[] header, QuicFrame frame, byte[] cid) throws Exception {
            var result = new CompletableFuture<Long>();
            synchronized (this) {
                prefix = header;
                expectedCid = cid;
                pending = frame;
                forwarded = result;
            }
            peer.send(frame, lost -> {
            }, true);
            return result.get(3, TimeUnit.SECONDS);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket) {
                for (var frame : packet.getFrames())
                    if (frame instanceof AckFrame ack)
                        acks.add(ack);
            }
            super.received(time, datagram, packet);
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            var data = socket.takeDeferred();
            if (data == null)
                return;
            try {
                int offset = data.getOffset();
                for (var packet : packets) {
                    if (packet instanceof HandshakePacket && (handshake == null || packet.getSize() < handshake.length)) {
                        handshake = Arrays.copyOfRange(data.getData(), offset, offset + packet.getSize());
                    }
                    if (pending != null && packet.getFrames().contains(pending)) {
                        assertEquals(1, packets.size());
                        assertArrayEquals(expectedCid, packet.getDestinationConnectionId());
                        byte[] pair = ByteBuffer.allocate(prefix.length + data.getLength()).put(prefix).put(data.getData(), data.getOffset(), data.getLength()).array();
                        assertTrue(pair.length <= 1200);
                        socket.sendPrepared(new DatagramPacket(pair, pair.length, data.getSocketAddress()));
                        pending = null;
                        forwarded.complete(packet.getPacketNumber());
                        return;
                    }
                    offset += packet.getSize();
                }
                socket.sendPrepared(data);
            } catch (Exception | AssertionError failure) {
                if (pending != null)
                    forwarded.completeExceptionally(failure);
                else
                    throw new AssertionError(failure);
            }
        }
    }
}
