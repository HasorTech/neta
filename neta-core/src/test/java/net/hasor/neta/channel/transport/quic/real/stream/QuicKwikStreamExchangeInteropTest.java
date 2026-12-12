/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static net.hasor.neta.channel.transport.quic.real.KwikEndpoints.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikStreamExchangeInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,false,0", "V2,false,0", "V1,true,0", "V2,true,0", "V1,false,1", "V2,false,1", "V1,false,2", "V2,false,2", "V1,true,2", "V2,true,2" })
    void kwikClientExchangesWithNetaStreamChannel(QuicConnection.QuicVersion version, boolean large, int drops) throws Exception {
        var manager = new NetManager();
        var loss = new StreamPacketLoss(drops, version, Role.Server);
        try (var socket = new StreamPacketSocket(loss.gate)) {
            var connection = new CompletableFuture<QuicChannel>();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> {
                        stream.sendData(event.getData() + "\n");
                        connection.complete(stream.getParent());
                    });
                }
            }, config(version, true).setStreamMode(QuicChannelMode.STREAM));
            var peer = client(listener.getListenPort(), version).socketFactory(destination -> socket).logger(loss).build();
            try {
                peer.connect();
                loss.install((QuicConnectionImpl) peer);
                assertEquals(version, peer.getQuicVersion());
                var stream = peer.createStream(true);
                byte[] line = linePayload(large);
                stream.getOutputStream().write(line);
                stream.getOutputStream().flush();
                assertArrayEquals(line, stream.getInputStream().readNBytes(line.length));
                var channel = connection.get(3, TimeUnit.SECONDS);
                assertEquals(ALPN, channel.getSslContext().getApplicationProtocol());
                assertEquals("TLSv1.3", channel.getSslContext().getProtocol());
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                if (large) {
                    socket.verifyLargeTransfer();
                }
                loss.verify();
                stream.getOutputStream().close();
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false,0", "V2,false,0", "V1,true,0", "V2,true,0", "V1,false,1", "V2,false,1", "V1,false,2", "V2,false,2", "V1,true,2", "V2,true,2" })
    void netaStreamChannelExchangesWithKwikServer(QuicConnection.QuicVersion version, boolean large, int drops) throws Exception {
        var manager = new NetManager();
        var loss = new StreamPacketLoss(drops, version, Role.Client);
        try (var socket = new StreamPacketSocket(loss.gate)) {
            var server = server(socket, version, loss);
            try {
                byte[] line = linePayload(large);
                var observed = new CompletableFuture<byte[]>();
                var peer = new CompletableFuture<QuicConnection>();
                server.registerApplicationProtocol(ALPN, (protocol, connection) -> {
                    peer.complete(connection);
                    return new ApplicationProtocolConnection() {
                        @Override
                        public void acceptPeerInitiatedStream(QuicStream stream) {
                            try {
                                assertEquals(version, connection.getQuicVersion());
                                byte[] data = stream.getInputStream().readNBytes(line.length);
                                stream.getOutputStream().write(data);
                                stream.getOutputStream().flush();
                                observed.complete(data);
                            } catch (IOException | AssertionError e) {
                                observed.completeExceptionally(e);
                            }
                        }
                    };
                });
                server.start();
                var reply = new CompletableFuture<String>();
                var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                        ctx.addLast(new QuicMessageByteBufDuplex());
                        ctx.addLastDecoder(new LineBasedFrameHandler());
                        ctx.addLast(new StringDuplex());
                        stream.subscribe(event -> reply.complete((String) event.getData()));
                    }
                }, config(version, false).setStreamMode(QuicChannelMode.STREAM)).get(6, TimeUnit.SECONDS);
                assertEquals("TLSv1.3", channel.getSslContext().getProtocol());
                assertEquals(ALPN, channel.getSslContext().getApplicationProtocol());
                loss.install((QuicConnectionImpl) peer.get(5, TimeUnit.SECONDS));
                var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                stream.sendData(new String(line, StandardCharsets.US_ASCII)).get(3, TimeUnit.SECONDS);
                assertArrayEquals(line, observed.get(5, TimeUnit.SECONDS));
                assertEquals(new String(line, 0, line.length - 1, StandardCharsets.US_ASCII), reply.get(5, TimeUnit.SECONDS));
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                if (large) {
                    socket.verifyLargeTransfer();
                }
                loss.verify();
            } finally {
                closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class StreamPacketLoss extends KwikApplicationPacketTrace {
        private final KwikApplicationReceiveGate gate;
        private final int                        target;
        private final List<Long>                 dropped = new ArrayList<>();
        private final BitSet                     missing = new BitSet();

        StreamPacketLoss(int target, QuicConnection.QuicVersion version, Role sender) {
            this(target, target == 0 ? null : new KwikApplicationReceiveGate(version, sender));
        }

        private StreamPacketLoss(int target, KwikApplicationReceiveGate gate) {
            super(gate);
            this.target = target;
            this.gate = gate;
        }

        void install(QuicConnectionImpl connection) {
            if (this.gate != null) {
                this.gate.arm(connection, (packet, size) -> discard(packet));
            }
        }

        private synchronized boolean discard(QuicPacket packet) {
            boolean drop = dropped.size() < target;
            boolean hasStreamData = false;
            for (var frame : packet.getFrames()) {
                if (frame instanceof StreamFrame data && data.getStreamId() == 0 && data.getLength() > 0) {
                    int offset = Math.toIntExact(data.getOffset());
                    if (drop) {
                        missing.set(offset, offset + data.getLength());
                    } else if (packet.getPacketNumber() > dropped.get(dropped.size() - 1)) {
                        missing.clear(offset, offset + data.getLength());
                    }
                    hasStreamData = true;
                }
            }
            if (drop && hasStreamData) {
                dropped.add(packet.getPacketNumber());
                return true;
            }
            return false;
        }

        synchronized void verify() {
            assertEquals(target, Set.copyOf(dropped).size(), "distinct discarded STREAM packet numbers");
            assertTrue(missing.isEmpty(), "missing stream offsets after recovery: " + missing);
        }
    }

    private static byte[] linePayload(boolean large) {
        String text = large ? "0123456789abcdef".repeat(4096) : "quic-peer";
        return (text + "\n").getBytes(StandardCharsets.US_ASCII);
    }

    private static final class StreamPacketSocket extends KwikFeedbackSocket {
        private final AtomicInteger largest  = new AtomicInteger();
        private final AtomicInteger received = new AtomicInteger();

        StreamPacketSocket() throws SocketException {
            this(null);
        }

        StreamPacketSocket(KwikApplicationReceiveGate gate) throws SocketException {
            super(gate);
        }

        @Override
        protected void beforeDelivery(DatagramPacket packet) {
            if (packet.getLength() > 0 && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                largest.accumulateAndGet(packet.getLength(), Math::max);
                received.incrementAndGet();
            }
        }

        void verifyLargeTransfer() {
            assertTrue(received.get() >= 55, "64 KiB must span at least 55 UDP datagrams");
            assertTrue(largest.get() <= 1200, "largest short-header UDP datagram was " + largest.get());
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void largeMessageModeWriteDeliversFin(QuicConnection.QuicVersion version) throws Exception {
        byte[] payload = Arrays.copyOf(linePayload(true), 65_536);
        var manager = new NetManager();
        try (var socket = new StreamPacketSocket(); var server = server(socket, version)) {
            var observed = new CompletableFuture<byte[]>();
            server.registerApplicationProtocol(ALPN, (protocol, peer) -> new ApplicationProtocolConnection() {
                @Override
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        byte[] bytes = stream.getInputStream().readAllBytes();
                        stream.getOutputStream().write(bytes);
                        stream.getOutputStream().close();
                        observed.complete(bytes);
                    } catch (IOException e) {
                        observed.completeExceptionally(e);
                    }
                }
            });
            server.start();
            var reply = new CompletableFuture<byte[]>();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), KwikStreamMessages.receive(reply, null), config(version, false)).get(6, TimeUnit.SECONDS);
            channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(payload), true)).get(5, TimeUnit.SECONDS);
            assertArrayEquals(payload, observed.get(5, TimeUnit.SECONDS));
            assertArrayEquals(payload, reply.get(5, TimeUnit.SECONDS));
            socket.verifyLargeTransfer();
        } finally {
            manager.shutdown();
        }
    }
}
