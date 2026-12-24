/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.MaxStreamDataFrame;
import tech.kwik.core.frame.ResetStreamFrame;
import tech.kwik.core.frame.StopSendingFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnectionConfig;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikIdleStreamInteropTest {
    private static final byte[] MESSAGE = "idle-stream\n".getBytes(StandardCharsets.US_ASCII);

    private static final int CREDIT        = 8192;
    private static final int CREDIT_ROUNDS = 7;

    static List<Arguments> idleStreamCases() {
        List<Arguments> cases = new ArrayList<>();
        for (boolean server : List.of(false, true)) {
            for (var version : List.of(QuicVersion.V1, QuicVersion.V2)) {
                for (var mode : QuicChannelMode.values()) {
                    for (String direction : List.of("bidi", "send", "receive", "progress")) {
                        cases.add(Arguments.of(server, version, mode, direction));
                    }
                }
            }
        }
        return cases;
    }

    @ParameterizedTest
    @MethodSource("idleStreamCases")
    void idleStreamResetsWhileParentRemainsUsable(boolean server, QuicVersion version, QuicChannelMode mode, String direction) throws Exception {
        var settings = KwikEndpoints.config(version, server).setStreamIdleTimeoutMs(750).setStreamMode(mode);
        CompletableFuture<QuicChannel> connected = new CompletableFuture<>();
        CompletableFuture<Long> received = new CompletableFuture<>();
        CompletableFuture<QuicIdleTimeoutException> expired = new CompletableFuture<>();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getError() instanceof QuicIdleTimeoutException idle) {
                        expired.complete(idle);
                    } else if ("idle-stream".equals(event.getData())) {
                        received.complete(stream.getStreamId());
                    }
                });
            } else if (mode == QuicChannelMode.CHANNEL && ctx.getChannel() instanceof QuicChannel parent) {
                parent.subscribe(event -> {
                    if (event.getError() instanceof QuicIdleTimeoutException idle) {
                        expired.complete(idle);
                    } else if (event.getData() instanceof QuicMessage message) {
                        try {
                            if (message.content() != null && Arrays.equals(MESSAGE, message.content().asByteArray())) {
                                received.complete(message.streamId());
                            }
                        } finally {
                            message.release();
                        }
                    }
                });
            }
        };
        var manager = new NetManager();
        var peerConnection = new CompletableFuture<QuicConnection>();
        var peerData = new CompletableFuture<byte[]>();
        var trace = new IdleTrace();
        boolean bidi = "bidi".equals(direction);
        boolean receiveOnly = "receive".equals(direction);
        boolean progress = "progress".equals(direction);
        byte[] payload = progress ? ("x".repeat(CREDIT * CREDIT_ROUNDS - 1) + "\n").getBytes(StandardCharsets.US_ASCII) : MESSAGE;
        Consumer<QuicStream> accept = stream -> {
            try {
                byte[] data;
                if (progress) {
                    var input = stream.getInputStream();
                    data = new byte[payload.length];
                    for (int offset = 0; offset < data.length; offset += CREDIT) {
                        if (offset > 0) {
                            Thread.sleep(220);
                        }
                        assertEquals(CREDIT, input.readNBytes(data, offset, CREDIT));
                    }
                } else {
                    data = stream.getInputStream().readNBytes(MESSAGE.length);
                }
                if (bidi) {
                    stream.getOutputStream().write(data);
                    stream.getOutputStream().flush();
                }
                peerData.complete(data);
            } catch (IOException | InterruptedException | AssertionError failure) {
                peerData.completeExceptionally(failure);
            }
        };
        QuicClientConnection client = null;
        ServerConnector listener = null;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            try {
                QuicChannel channel;
                if (server) {
                    var netaListener = manager.bind(new InetSocketAddress("127.0.0.1", 0), setup, settings);
                    KwikEndpoints.onConnection(netaListener, connected::complete);
                    client = KwikEndpoints.client(netaListener.getListenPort(), version).logger(trace).build();
                    client.setPeerInitiatedStreamCallback(accept);
                    if (progress) {
                        client.setDefaultUnidirectionalStreamReceiveBufferSize(CREDIT);
                    }
                    client.connect();
                    peerConnection.complete(client);
                    channel = connected.get(5, TimeUnit.SECONDS);
                } else {
                    if (progress) {
                        listener = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(ServerConnectionConfig.builder().maxConnectionBufferSize(CREDIT).maxBidirectionalStreamBufferSize(CREDIT).maxUnidirectionalStreamBufferSize(CREDIT).maxOpenPeerInitiatedUnidirectionalStreams(4).maxOpenPeerInitiatedBidirectionalStreams(4).build()).build();
                    } else {
                        listener = KwikEndpoints.serverWithRetryClock(socket, version, trace);
                    }
                    listener.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> {
                        peerConnection.complete(peer);
                        return new ApplicationProtocolConnection() {
                            @Override
                            public void acceptPeerInitiatedStream(QuicStream stream) {
                                accept.accept(stream);
                            }
                        };
                    });
                    listener.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), setup, settings).get(5, TimeUnit.SECONDS);
                }
                long streamId;
                long sentAt = System.nanoTime();
                if (receiveOnly) {
                    var stream = peerConnection.get(3, TimeUnit.SECONDS).createStream(false);
                    stream.getOutputStream().write(MESSAGE);
                    stream.getOutputStream().flush();
                    streamId = received.get(3, TimeUnit.SECONDS);
                    assertEquals(stream.getStreamId(), streamId);
                    assertEquals(2, streamId & 2);
                } else {
                    if (mode == QuicChannelMode.CHANNEL) {
                        streamId = bidi ? channel.allocateBidiStreamId() : channel.allocateUniStreamId();
                        channel.sendData(QuicMessage.of(streamId, ByteBuf.wrap(payload.clone()))).get(5, TimeUnit.SECONDS);
                    } else {
                        var stream = bidi ? channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS) : channel.newUniStreamAsync().get(3, TimeUnit.SECONDS);
                        streamId = stream.getStreamId();
                        stream.sendData(new String(payload, StandardCharsets.US_ASCII)).get(5, TimeUnit.SECONDS);
                    }
                    assertArrayEquals(payload, peerData.get(3, TimeUnit.SECONDS));
                    if (bidi) {
                        assertEquals(streamId, received.get(3, TimeUnit.SECONDS));
                    }
                }
                if (progress) {
                    assertTrue(System.nanoTime() - sentAt > TimeUnit.MILLISECONDS.toNanos(750));
                    assertTrue(trace.creditUpdates(streamId) >= CREDIT_ROUNDS - 1);
                }
                // Local expiry and peer observations are independent. Neither implies the other.
                List<CompletableFuture<?>> expected = new ArrayList<>();
                expected.add(expired);
                if (!receiveOnly) {
                    expected.add(trace.reset);
                }
                if (bidi || receiveOnly) {
                    expected.add(trace.stop);
                }
                try {
                    CompletableFuture.allOf(expected.toArray(CompletableFuture[]::new)).get(4, TimeUnit.SECONDS);
                } catch (TimeoutException failure) {
                    throw new AssertionError("Stream " + streamId + ": local idle=" + expired.isDone() + ", RESET_STREAM=" + trace.reset.isDone() + ", STOP_SENDING=" + trace.stop.isDone() + ", connection closed=" + channel.isClose() + ", open streams=" + channel.getOpenStreams(), failure);
                }
                assertFalse(expired.join().isConnectionLevel());
                if (!receiveOnly) {
                    var reset = trace.reset.join();
                    assertEquals(streamId, reset.getStreamId());
                    assertEquals(0, reset.getErrorCode());
                }
                if (bidi || receiveOnly) {
                    var stop = trace.stop.join();
                    assertEquals(streamId, stop.getStreamId());
                    assertEquals(0, stop.getErrorCode());
                }
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                if (receiveOnly) {
                    assertFalse(trace.reset.isDone());
                } else if (!bidi) {
                    assertFalse(trace.stop.isDone());
                }
            } finally {
                if (client != null) {
                    client.close();
                }
                if (listener != null) {
                    listener.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class IdleTrace extends NullLogger {
        final CompletableFuture<ResetStreamFrame> reset  = new CompletableFuture<>();
        final CompletableFuture<StopSendingFrame> stop   = new CompletableFuture<>();
        final List<MaxStreamDataFrame>            limits = new ArrayList<>();

        synchronized long creditUpdates(long streamId) {
            return limits.stream().filter(frame -> frame.getStreamId() == streamId).map(MaxStreamDataFrame::getMaxData).distinct().count();
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof MaxStreamDataFrame limit) {
                        limits.add(limit);
                    }
                }
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof ResetStreamFrame resetFrame) {
                    reset.complete(resetFrame);
                } else if (frame instanceof StopSendingFrame stopFrame) {
                    stop.complete(stopFrame);
                }
            }
        }
    }
}
