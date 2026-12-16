/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class QuicKwikEcnFeedbackInteropTest {
    private static final String REQUEST = "ecn-check\n";

    @ParameterizedTest
    @CsvSource({ "true,V1,0", "true,V1,1", "true,V2,0", "true,V2,1", "false,V1,0", "false,V1,1", "false,V2,0", "false,V2,1" })
    void ignoresCeWithoutValidatedMarking(boolean netaServer, QuicVersion version, int ce) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        var connected = new CompletableFuture<QuicChannel>();
        var echoed = new CompletableFuture<String>();
        var echoWritten = new CompletableFuture<Void>();
        var trace = new FeedbackTrace(ce);
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                ProtoInitializer context = ctx -> {
                    if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                        ctx.addLast(new QuicMessageByteBufDuplex());
                        ctx.addLastDecoder(new LineBasedFrameHandler());
                        ctx.addLast(new StringDuplex());
                        stream.subscribe(event -> echoed.complete((String) event.getData()));
                    }
                };
                QuicConnection peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), context, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(destination -> socket).build();
                    client.connect();
                    client.setPeerInitiatedStreamCallback(stream -> echo(stream, echoWritten));
                    peer = client;
                    channel = connected.get(5, TimeUnit.SECONDS);
                } else {
                    var peerConnected = new CompletableFuture<QuicConnection>();
                    server = KwikEndpoints.server(socket, version, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        peerConnected.complete(connection);
                        return new ApplicationProtocolConnection() {
                            @Override
                            public void acceptPeerInitiatedStream(QuicStream stream) {
                                echo(stream, echoWritten);
                            }
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), context, settings).get(5, TimeUnit.SECONDS);
                    peer = peerConnected.get(5, TimeUnit.SECONDS);
                }
                assertEquals(version, peer.getQuicVersion());
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                long before = channel.getQuicMonitor().getCongestionWindow();
                long ect0Before = QuicTlsTestSupport.committedEct0Packets(channel);
                trace.peer = (QuicConnectionImpl) peer;
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var feedback = trace.sent.get(4, TimeUnit.SECONDS);
                assertEquals(ce, feedback.ce);
                assertEquals(0, feedback.ect0);
                assertEquals(0, feedback.ect1);
                assertEquals(ect0Before, QuicTlsTestSupport.committedEct0Packets(channel), "the PING added no ECT(0) mark");
                assertTrue(channel.getQuicMonitor().getCongestionWindow() >= before, "CE without validated marking decreased the window");

                var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                stream.sendData(REQUEST).get(3, TimeUnit.SECONDS);
                echoWritten.get(5, TimeUnit.SECONDS);
                assertEquals(REQUEST.stripTrailing(), echoed.get(5, TimeUnit.SECONDS));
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

    private static void echo(QuicStream stream, CompletableFuture<Void> written) {
        try {
            var data = stream.getInputStream().readNBytes(REQUEST.getBytes(US_ASCII).length);
            stream.getOutputStream().write(data);
            stream.getOutputStream().flush();
            written.complete(null);
        } catch (IOException e) {
            written.completeExceptionally(e);
        }
    }

    private static final class FeedbackTrace extends NullLogger {
        private final    AtomicLong                  pingNumber = new AtomicLong(-1);
        private final    CompletableFuture<EcnFrame> sent       = new CompletableFuture<>();
        private final    int                         ce;
        private volatile QuicConnectionImpl          peer;

        FeedbackTrace(int ce) {
            this.ce = ce;
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (peer == null || !(packet instanceof ShortHeaderPacket) || packet.getFrames().stream().noneMatch(PingFrame.class::isInstance)) {
                return;
            }
            long number = packet.getPacketNumber();
            if (pingNumber.compareAndSet(-1, number)) {
                peer.send(new EcnFrame(new AckFrame(number), 0, 0, ce), lost -> {
                }, true);
                // Let the sender emit ACK_ECN before normal receive processing schedules an ACK.
                try {
                    sent.get(3, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new AssertionError("Kwik did not send ECN feedback", failure);
                }
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(pingNumber.get()))) {
                        if (ack instanceof EcnFrame ecn) {
                            sent.complete(ecn);
                        } else {
                            sent.completeExceptionally(new AssertionError("Ordinary ACK preceded the ECN feedback"));
                        }
                    }
                }
            }
        }
    }

    private static final class EcnFrame extends AckFrame {
        final long ect0;
        final long ect1;
        final long ce;

        EcnFrame(AckFrame ack, long ect0, long ect1, long ce) {
            super(Version.getDefault(), ack.getAcknowledgedRanges(), ack.getAckDelay());
            this.ect0 = ect0;
            this.ect1 = ect1;
            this.ce = ce;
        }

        @Override
        public int getFrameLength() {
            return super.getFrameLength() + VariableLengthInteger.bytesNeeded(ect0) + VariableLengthInteger.bytesNeeded(ect1) + VariableLengthInteger.bytesNeeded(ce);
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            int start = buffer.position();
            super.serialize(buffer);
            buffer.put(start, (byte) 0x03);
            VariableLengthInteger.encode(ect0, buffer);
            VariableLengthInteger.encode(ect1, buffer);
            VariableLengthInteger.encode(ce, buffer);
        }
    }
}
