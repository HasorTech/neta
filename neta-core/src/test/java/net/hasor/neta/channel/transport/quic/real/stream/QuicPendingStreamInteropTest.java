/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.ResetStreamFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicPendingStreamInteropTest {

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    @Timeout(20)
    void automaticStreamIdsFollowExplicitMessageStreams(boolean server, QuicVersion version) throws Exception {
        int first = server ? 1 : 0;
        var streams = new HashMap<Integer, CompletableFuture<QuicStream>>();
        for (int offset : List.of(8, 10, 12, 14)) {
            streams.put(first + offset, new CompletableFuture<>());
        }
        Consumer<QuicStream> accept = stream -> {
            var expected = streams.get(stream.getStreamId());
            if (expected != null) {
                expected.complete(stream);
            }
        };
        var connected = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, server);
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            if (server) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                }, settings);
                KwikEndpoints.onConnection(listener, connected::complete);
                var client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(destination -> socket).maxOpenPeerInitiatedBidirectionalStreams(4).maxOpenPeerInitiatedUnidirectionalStreams(4).build();
                try {
                    client.setPeerInitiatedStreamCallback(accept);
                    client.connect();
                    checkAllocation(connected.get(5, TimeUnit.SECONDS), first, streams);
                } finally {
                    client.close();
                }
            } else {
                try (var connector = KwikEndpoints.serverWithRetryClock(socket, version, new NullLogger())) {
                    connector.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                        @Override
                        public void acceptPeerInitiatedStream(QuicStream stream) {
                            accept.accept(stream);
                        }
                    });
                    connector.start();
                    var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    checkAllocation(channel, first, streams);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void checkAllocation(QuicChannel channel, int first, Map<Integer, CompletableFuture<QuicStream>> streams) throws Exception {
        for (boolean bidi : List.of(true, false)) {
            int explicit = first + (bidi ? 8 : 10);
            channel.sendData(QuicMessage.of(explicit, ByteBuf.wrap(new byte[] { 1 }), true)).get(3, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 1 }, streams.get(explicit).get(3, TimeUnit.SECONDS).getInputStream().readAllBytes());
            long next = bidi ? channel.allocateBidiStreamId() : channel.allocateUniStreamId();
            assertEquals(explicit + 4, next);
            channel.sendData(QuicMessage.of(next, ByteBuf.wrap(new byte[] { 2 }), true)).get(3, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 2 }, streams.get(explicit + 4).get(3, TimeUnit.SECONDS).getInputStream().readAllBytes());
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,V1,stream", "false,V2,stream", "true,V1,stream", "true,V2,stream", "false,V1,reset", "false,V2,reset", "true,V1,reset", "true,V2,reset", "false,V1,stop", "true,V2,stop", "false,V2,stop", "true,V1,stop" })
    @Timeout(30)
    void pendingLocalStreamReceivesPeerFrames(boolean server, QuicVersion version, String action) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<byte[]> received = new CompletableFuture<>();
        CompletableFuture<QuicStopSendingException> stopped = new CompletableFuture<>();
        CompletableFuture<Throwable> reset = new CompletableFuture<>();
        CompletableFuture<QuicChannel> connected = new CompletableFuture<>();
        long firstId = server ? 1 : 0;
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream && stream.getStreamId() == firstId) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder("receive", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> destination) {
                        while (source.hasMore()) {
                            ByteBuf data = source.takeMessage();
                            if (data.readableBytes() > 0) {
                                received.complete(data.asByteArray());
                            }
                            data.release();
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext ctx, Throwable error, ProtoExceptionHolder holder) {
                        reset.complete(error);
                        return ProtoStatus.Next;
                    }
                });
                stream.subscribe(event -> {
                    if (event.getError() instanceof QuicStopSendingException stop) {
                        stopped.complete(stop);
                    }
                });
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Stream initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        var config = KwikEndpoints.config(version, server).setStreamMode(QuicChannelMode.STREAM);
        var trace = new FrameTrace(firstId, action);
        var lowerStream = new CompletableFuture<QuicStream>();
        var higherStream = new CompletableFuture<QuicStream>();
        java.util.function.Consumer<QuicStream> accept = stream -> {
            if (stream.getStreamId() == firstId) {
                lowerStream.complete(stream);
            } else if (stream.getStreamId() == firstId + 4) {
                higherStream.complete(stream);
            }
        };
        var manager = new NetManager();
        QuicClientConnection client = null;
        ServerConnector connector = null;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            QuicChannel channel;
            if (server) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, config);
                KwikEndpoints.onConnection(listener, connected::complete);
                client = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
                client.setPeerInitiatedStreamCallback(accept);
                client.connect();
                channel = connected.get(5, TimeUnit.SECONDS);
            } else {
                // A wall-clock adjustment between Retry and the next Initial must not invalidate the peer token.
                connector = KwikEndpoints.serverWithRetryClock(socket, version, trace);
                connector.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    @Override
                    public void acceptPeerInitiatedStream(QuicStream stream) {
                        accept.accept(stream);
                    }
                });
                connector.start();
                channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, config).get(5, TimeUnit.SECONDS);
            }
            CompletableFuture<Future<QuicStreamChannel>> first = CompletableFuture.supplyAsync(channel::newBidiStreamAsync);
            assertTrue(entered.await(4, TimeUnit.SECONDS), "First stream initializer was not called");
            QuicStreamChannel higher = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            higher.sendRawData(new byte[] { 1 }).get(3, TimeUnit.SECONDS);
            assertEquals(1, higherStream.get(3, TimeUnit.SECONDS).getInputStream().read());
            var lower = lowerStream.get(3, TimeUnit.SECONDS);
            switch (action) {
                case "stop" -> lower.abortReading(42);
                case "reset" -> lower.resetStream(42);
                case "stream" -> {
                    try (var output = lower.getOutputStream()) {
                        output.write(new byte[] { 97, 98, 99 });
                    }
                }
                default -> throw new AssertionError(action);
            }
            trace.processed.get(5, TimeUnit.SECONDS);
            release.countDown();
            assertNotNull(first.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            if (action.equals("stream")) {
                assertArrayEquals(new byte[] { 97, 98, 99 }, received.get(3, TimeUnit.SECONDS));
            } else if (action.equals("stop")) {
                QuicStopSendingException stop = stopped.get(3, TimeUnit.SECONDS);
                assertEquals(42, stop.getErrorCode());
                assertEquals(firstId, stop.getStreamId());
            } else {
                assertInstanceOf(QuicStreamResetException.class, reset.get(3, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
            if (client != null) {
                client.close();
            }
            if (connector != null) {
                connector.close();
            }
            manager.shutdown();
        }
    }

    private static final class FrameTrace extends NullLogger {
        private final long                    streamId;
        private final String                  action;
        private final Set<Long>               sentNumbers         = new HashSet<>();
        private final Set<Long>               acknowledgedNumbers = new HashSet<>();
        final         CompletableFuture<Void> processed           = new CompletableFuture<>();

        FrameTrace(long streamId, String action) {
            this.streamId = streamId;
            this.action = action;
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (("reset".equals(action) && frame instanceof ResetStreamFrame reset && reset.getStreamId() == streamId && reset.getErrorCode() == 42) || ("stream".equals(action) && frame instanceof StreamFrame stream && stream.getStreamId() == streamId && stream.isFinal())) {
                        sentNumbers.add(packet.getPacketNumber());
                        if (acknowledgedNumbers.contains(packet.getPacketNumber())) {
                            processed.complete(null);
                        }
                    }
                }
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket) {
                for (var frame : packet.getFrames()) {
                    if ("stop".equals(action) && frame instanceof ResetStreamFrame reset && reset.getStreamId() == streamId && reset.getErrorCode() == 42) {
                        processed.complete(null);
                    } else if (!"stop".equals(action) && frame instanceof AckFrame ack) {
                        ack.getAckedPacketNumbers().forEach(acknowledgedNumbers::add);
                        if (sentNumbers.stream().anyMatch(acknowledgedNumbers::contains)) {
                            processed.complete(null);
                        }
                    }
                }
            }
        }
    }
}
