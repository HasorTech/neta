/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicWriteCreditTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.MaxDataFrame;
import tech.kwik.core.frame.MaxStreamDataFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikSendCreditInteropTest {
    private enum Mode {
        STREAM,
        MESSAGE,
        CLOSE
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,STREAM", "true,V2,STREAM", "false,V1,STREAM", "false,V2,STREAM", "true,V1,MESSAGE", "true,V2,MESSAGE", "false,V1,MESSAGE", "false,V2,MESSAGE", "true,V1,CLOSE", "true,V2,CLOSE", "false,V1,CLOSE", "false,V2,CLOSE" })
    void independentWriteCredit(boolean netaServer, QuicVersion version, Mode mode) throws Exception {
        var trace = new WireStream();
        exchange(netaServer, version, mode == Mode.MESSAGE, null, trace, (channel, peer, stream) -> exercise(channel, peer, stream, trace, mode));
    }

    @FunctionalInterface
    private interface Exchange {
        void run(QuicChannel channel, QuicConnectionImpl peer, CompletableFuture<QuicStream> stream) throws Exception;
    }

    private void exchange(boolean netaServer, QuicVersion version, boolean mux, KwikApplicationReceiveGate gate, NullLogger trace, Exchange test) throws Exception {
        var stream = new CompletableFuture<QuicStream>();
        var ready = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(mux ? QuicChannelMode.CHANNEL : QuicChannelMode.STREAM);
        Consumer<TransportParameters> initialLimits = tp -> {
            tp.setInitialMaxData(25);
            tp.setInitialMaxStreamDataBidiRemote(17);
        };
        var manager = new NetManager();
        try (var socket = new KwikFeedbackSocket(gate)) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                QuicConnection peer;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    }, settings);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    KwikTransportPeer.configureClientTransportParameters(client, version, initialLimits);
                    client.setPeerInitiatedStreamCallback(stream::complete);
                    client.connect();
                    peer = client;
                    channel = ready.get(5, TimeUnit.SECONDS);
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    server = KwikTransportPeer.open(socket, version, initialLimits, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        accepted.complete(connection);
                        return new ApplicationProtocolConnection() {
                            @Override
                            public void acceptPeerInitiatedStream(QuicStream incoming) {
                                stream.complete(incoming);
                            }
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                test.run(channel, (QuicConnectionImpl) peer, stream);
                channel.close().get(3, TimeUnit.SECONDS);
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

    @ParameterizedTest
    @CsvSource({ "true,V1,false,SHARED", "true,V1,false,LOSS", "true,V1,true,SHARED", "true,V1,true,CLOSE", "true,V1,true,PRIORITY", "true,V1,false,PRIORITY", "true,V1,true,BLOCK_HIGH", "true,V1,false,BLOCK_HIGH", "true,V2,false,SHARED", "true,V2,false,LOSS", "true,V2,true,SHARED", "true,V2,true,CLOSE", "true,V2,true,PRIORITY", "true,V2,false,PRIORITY", "true,V2,true,BLOCK_HIGH", "true,V2,false,BLOCK_HIGH", "false,V1,false,SHARED", "false,V1,false,LOSS", "false,V1,true,SHARED", "false,V1,true,CLOSE", "false,V1,true,PRIORITY", "false,V1,false,PRIORITY", "false,V1,true,BLOCK_HIGH",
            "false,V1,false,BLOCK_HIGH", "false,V2,false,SHARED", "false,V2,false,LOSS", "false,V2,true,SHARED", "false,V2,true,CLOSE", "false,V2,true,PRIORITY", "false,V2,false,PRIORITY", "false,V2,true,BLOCK_HIGH", "false,V2,false,BLOCK_HIGH" })
    void sharedWriteCredit(boolean netaServer, QuicVersion version, boolean mux, KwikSharedCredit.Scenario scenario) throws Exception {
        var credit = new KwikSharedCredit(netaServer ? 1 : 0, scenario);
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        exchange(netaServer, version, mux, gate, new KwikApplicationPacketTrace(gate), (channel, peer, ignored) -> credit.exercise(channel, peer, mux, gate));
    }

    private void exercise(QuicChannel channel, QuicConnectionImpl peer, CompletableFuture<QuicStream> incoming, WireStream trace, Mode mode) throws Exception {
        long window = channel.getQuicMonitor().getCongestionWindow();
        assertEquals(12_000, window);
        var child = mode == Mode.MESSAGE ? null : channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
        byte[] payload = "x".repeat(mode == Mode.CLOSE ? 16_384 : 64).getBytes(US_ASCII);
        Future<?> write = child == null ? channel.sendData(QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(payload), true)) : child.sendData(ByteBuf.wrap(payload));
        var stream = incoming.get(3, TimeUnit.SECONDS);
        trace.checkpoint(channel, write, 17, window);
        if (mode == Mode.CLOSE) {
            child.closeNow();
            assertThrows(ExecutionException.class, () -> write.get(3, TimeUnit.SECONDS));
            assertEquals(17, trace.finalOffset.get(3, TimeUnit.SECONDS));
        } else {
            var shutdown = child == null ? null : child.shutdownOutput();
            if (shutdown != null)
                assertFalse(shutdown.isDone());
            peer.send(new MaxStreamDataFrame(stream.getStreamId(), 128), lost -> {
            }, true);
            trace.checkpoint(channel, write, 25, window);
            peer.send(new MaxDataFrame(128), lost -> {
            }, true);
            write.get(3, TimeUnit.SECONDS);
            if (shutdown != null)
                shutdown.get(3, TimeUnit.SECONDS);
            assertEquals(64, trace.finalOffset.get(3, TimeUnit.SECONDS));
        }
        int expected = mode == Mode.CLOSE ? 17 : 64;
        assertArrayEquals(Arrays.copyOf(payload, expected), stream.getInputStream().readAllBytes());
        QuicWriteCreditTestSupport.awaitWriters(channel, 0);
        channel.ping(2000).get(3, TimeUnit.SECONDS);
    }

    private static final class WireStream extends NullLogger {
        final   CompletableFuture<Long> finalOffset = new CompletableFuture<>();
        private long                    end;

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof StreamFrame data) {
                    long offset = data.getOffset() + data.getLength();
                    end = Math.max(end, offset);
                    if (data.isFinal())
                        finalOffset.complete(offset);
                    notifyAll();
                }
            }
        }

        void checkpoint(QuicChannel channel, Future<?> write, long limit, long window) throws Exception {
            synchronized (this) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (end < limit) {
                    long remaining = deadline - System.nanoTime();
                    assertTrue(remaining > 0, "stream stopped at offset " + end);
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
            }
            assertFalse(write.isDone());
            QuicWriteCreditTestSupport.awaitWriters(channel, 1);
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(window, channel.getQuicMonitor().getCongestionWindow());
            synchronized (this) {
                assertEquals(limit, end);
            }
        }
    }
}
