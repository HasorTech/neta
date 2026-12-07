/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicReceiveCreditTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.MaxDataFrame;
import tech.kwik.core.frame.MaxStreamDataFrame;
import tech.kwik.core.frame.ResetStreamFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikReceiveCreditInteropTest {
    private static final long MAX = (1L << 62) - 1;

    private enum Scenario {
        MAXIMUM,
        RESET,
        FIXED,
        CONNECTION_STREAM,
        CONNECTION_RESET,
        STREAM_STREAM,
        STREAM_RESET
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,MAXIMUM", "true,V2,MAXIMUM", "false,V1,MAXIMUM", "false,V2,MAXIMUM", "true,V1,RESET", "true,V2,RESET", "false,V1,RESET", "false,V2,RESET", "true,V1,FIXED", "true,V2,FIXED", "false,V1,FIXED", "false,V2,FIXED" })
    void accountsReceivedBytes(boolean netaServer, QuicVersion version, Scenario scenario) throws Exception {
        exchange(netaServer, version, scenario, false);
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,CONNECTION_STREAM", "true,V2,CONNECTION_STREAM", "false,V1,CONNECTION_STREAM", "false,V2,CONNECTION_STREAM", "true,V1,CONNECTION_RESET", "true,V2,CONNECTION_RESET", "false,V1,CONNECTION_RESET", "false,V2,CONNECTION_RESET", "true,V1,STREAM_STREAM", "true,V2,STREAM_STREAM", "false,V1,STREAM_STREAM", "false,V2,STREAM_STREAM", "true,V1,STREAM_RESET", "true,V2,STREAM_RESET", "false,V1,STREAM_RESET", "false,V2,STREAM_RESET" })
    void enforcesReceiveCreditAtTheExactStreamAndConnectionLimits(boolean netaServer, QuicVersion version, Scenario scenario) throws Exception {
        exchange(netaServer, version, scenario, true);
    }

    private void exchange(boolean netaServer, QuicVersion version, Scenario scenario, boolean boundary) throws Exception {
        int firstStream = netaServer ? 0 : 1;
        var sliding = scenario == Scenario.FIXED ? new KwikSlidingCredit(firstStream) : null;
        var gate = sliding == null ? null : new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client, sliding::recordPlaintext);
        var trace = new CreditTrace(version, netaServer, firstStream, sliding, gate);
        var ready = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        if (scenario == Scenario.MAXIMUM) {
            settings.setTpInitialFrameMaxData(MAX - 2).setTpInitialMaxStreamDataBidiRemote(MAX - 2);
        }
        if (scenario == Scenario.FIXED)
            settings.setTpInitialFrameMaxData(128).setTpInitialMaxStreamDataBidiRemote(64);
        int connectionLimit = (scenario == Scenario.CONNECTION_STREAM || scenario == Scenario.CONNECTION_RESET) ? 32 : 96;
        if (boundary)
            settings.setTpInitialFrameMaxData(connectionLimit).setTpInitialMaxStreamDataBidiRemote(64);
        var delivered = new CompletableFuture<String>();
        int expectedId = scenario == Scenario.RESET ? firstStream + 4 : firstStream;
        ProtoInitializer init = ctx -> {
            if (scenario != Scenario.FIXED && ctx.getChannel() instanceof QuicStreamChannel stream && stream.getStreamId() == expectedId) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLast(new StringDuplex());
                var data = new StringBuilder();
                stream.subscribe(event -> {
                    if (event.isInbound() && event.getData() instanceof String text) {
                        data.append(text);
                        if (data.length() >= (scenario == Scenario.RESET ? 20 : 4))
                            delivered.complete(data.toString());
                    }
                });
            }
        };
        var manager = new NetManager();
        try (var socket = new KwikFeedbackSocket(gate) {
            @Override
            public void send(DatagramPacket packet) throws IOException {
                trace.departure.set(System.nanoTime());
                boolean drop = trace.withhold && (packet.getData()[packet.getOffset()] & 0x80) == 0;
                trace.dropped.set(drop);
                if (!drop)
                    super.send(packet);
            }
        }) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnection peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), init, settings);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    client.connect();
                    peer = client;
                    channel = ready.get(5, TimeUnit.SECONDS);
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    server = KwikEndpoints.server(socket, version, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        accepted.complete(connection);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), init, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                var first = peer.createStream(true);
                assertEquals(firstStream, first.getStreamId());
                if (boundary) {
                    var initial = trace.parameters.awaitParameters();
                    assertEquals(connectionLimit, initial.getInitialMaxData());
                    assertEquals(64, initial.getInitialMaxStreamDataBidiRemote());
                    int limit = Math.min(connectionLimit, 64);
                    var kwik = (QuicConnectionImpl) peer;
                    var payload = new byte[] { 'x' };
                    trace.sendAndAwaitAck(kwik, new StreamFrame(firstStream, limit - 1, payload, false));
                    assertEquals(limit, QuicReceiveCreditTestSupport.received(channel));
                    boolean reset = scenario == Scenario.CONNECTION_RESET || scenario == Scenario.STREAM_RESET;
                    kwik.send(reset ? new ResetStreamFrame(firstStream, 0, limit + 1) : new StreamFrame(firstStream, limit, payload, false), lost -> {
                    }, true);
                    trace.assertTransportClose(3, reset ? 4 : 14);
                    return;
                }
                if (scenario == Scenario.MAXIMUM) {
                    var tp = trace.parameters.awaitParameters();
                    assertEquals(MAX - 2, tp.getInitialMaxData());
                    assertEquals(MAX - 2, tp.getInitialMaxStreamDataBidiRemote());
                    first.getOutputStream().write("abc".getBytes(US_ASCII));
                    first.getOutputStream().flush();
                    assertEquals(MAX, trace.connectionLimit.get(3, TimeUnit.SECONDS));
                    assertEquals(MAX, trace.streamLimit.get(3, TimeUnit.SECONDS));
                    first.getOutputStream().write('d');
                    first.getOutputStream().flush();
                    assertEquals("abcd", delivered.get(3, TimeUnit.SECONDS));
                    assertEquals(4, QuicReceiveCreditTestSupport.received(channel));
                    var stream = channel.findStream(firstStream);
                    assertEquals(MAX, channel.getMaxDataSize());
                    assertEquals(MAX, stream.getMaxDataSize());
                    assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> channel.sendMaxDataSize(MAX + 1).get(2, TimeUnit.SECONDS)).getCause());
                    assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> stream.sendMaxDataSize(MAX + 1).get(2, TimeUnit.SECONDS)).getCause());
                } else if (scenario == Scenario.FIXED) {
                    var initial = trace.parameters.awaitParameters();
                    assertEquals(128, initial.getInitialMaxData());
                    assertEquals(64, initial.getInitialMaxStreamDataBidiRemote());
                    long peerLimit = trace.peerParameters.awaitParameters().getInitialMaxData();
                    trace.sliding.exercise((QuicConnectionImpl) peer, first, channel, settings, peerLimit, initial.getAckDelayExponent(), gate);
                } else {
                    trace.withhold = true;
                    first.getOutputStream().write("a".repeat(40).getBytes(US_ASCII));
                    first.getOutputStream().flush();
                    assertEquals(40, trace.lost.get(3, TimeUnit.SECONDS));
                    first.resetStream(1);
                    trace.withhold = false;
                    var live = peer.createStream(true);
                    assertEquals(expectedId, live.getStreamId());
                    live.getOutputStream().write("b".repeat(20).getBytes(US_ASCII));
                    live.getOutputStream().close();
                    assertEquals("b".repeat(20), delivered.get(3, TimeUnit.SECONDS));
                    assertEquals(20, trace.liveEnd.get(3, TimeUnit.SECONDS));
                    assertEquals(40, trace.resetSize.get(3, TimeUnit.SECONDS));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (QuicReceiveCreditTestSupport.received(channel) < 60 && System.nanoTime() < deadline)
                        Thread.sleep(2);
                    assertEquals(60, QuicReceiveCreditTestSupport.received(channel));
                    assertFalse(trace.lostDataForwarded);
                }
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                channel.close().get(3, TimeUnit.SECONDS);
            } finally {
                trace.withhold = false;
                if (client != null)
                    client.close();
                if (server != null)
                    server.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class CreditTrace extends KwikApplicationPacketTrace {
        final    TransportParameterTrace    parameters;
        final    TransportParameterTrace    peerParameters;
        final    KwikSlidingCredit          sliding;
        final    ThreadLocal<Long>          departure       = new ThreadLocal<>();
        final    int                        firstStream;
        final    ThreadLocal<Boolean>       dropped         = new ThreadLocal<>();
        final    CompletableFuture<Long>    connectionLimit = new CompletableFuture<>();
        final    CompletableFuture<Long>    streamLimit     = new CompletableFuture<>();
        final    CompletableFuture<Integer> lost            = new CompletableFuture<>();
        final    CompletableFuture<Long>    liveEnd         = new CompletableFuture<>();
        final    CompletableFuture<Long>    resetSize       = new CompletableFuture<>();
        volatile boolean                    withhold;
        volatile boolean                    lostDataForwarded;

        CreditTrace(QuicVersion version, boolean netaServer, int firstStream, KwikSlidingCredit sliding, KwikApplicationReceiveGate gate) {
            super(gate);
            peerParameters = new TransportParameterTrace(version, netaServer ? Role.Client : Role.Server, true);
            this.sliding = sliding;
            parameters = new TransportParameterTrace(version, netaServer ? Role.Server : Role.Client);
            this.firstStream = firstStream;
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            super.received(time, datagram, packet);
            parameters.received(time, datagram, packet);
            for (var frame : packet.getFrames()) {
                if (frame instanceof MaxDataFrame max)
                    connectionLimit.complete(max.getMaxData());
                if (frame instanceof MaxStreamDataFrame max && max.getStreamId() == firstStream)
                    streamLimit.complete(max.getMaxData());
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            peerParameters.sent(time, packets);
            boolean discarded = Boolean.TRUE.equals(dropped.get());
            for (var packet : packets) {
                if (sliding != null && departure.get() != null)
                    sliding.sent(packet, departure.get());
                for (var frame : packet.getFrames()) {
                    if (frame instanceof StreamFrame data && data.getStreamId() == firstStream && data.getLength() > 0) {
                        if (discarded)
                            lost.complete(data.getLength());
                        else
                            lostDataForwarded = true;
                    }
                    if (!discarded && frame instanceof StreamFrame data && data.getStreamId() == firstStream + 4 && data.isFinal()) {
                        liveEnd.complete(data.getOffset() + data.getLength());
                    }
                    if (!discarded && frame instanceof ResetStreamFrame reset && reset.getStreamId() == firstStream && reset.getErrorCode() == 1) {
                        resetSize.complete(reset.getFinalSize());
                    }
                }
            }
        }
    }
}
