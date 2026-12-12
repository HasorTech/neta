/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.MaxDataFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikResumedCreditInteropTest {
    private static final byte[] PAYLOAD = "resumption-check\n".getBytes(US_ASCII);

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void appliesNewStreamAndDatagramCreditOnResumption(QuicVersion version, boolean netaServer) throws Exception {
        var manager = new NetManager();
        var ready = new LinkedBlockingQueue<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM).setTpInitialDatagramFrameMaxData(1200);
        var echo = new LinkedBlockingQueue<String>();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String line) {
                        if (netaServer)
                            stream.sendData(line + "\n");
                        else
                            echo.add(line);
                    }
                });
            }
        };
        try {
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), init, settings);
                KwikEndpoints.onConnection(listener, ready::add);
                int port = listener.getListenPort();
                QuicSessionTicket ticket = null;
                for (int limit : List.of(9, 3)) {
                    var trace = new Trace(true);
                    var builder = KwikEndpoints.client(port, version).enableDatagramExtension().logger(trace);
                    if (ticket != null)
                        builder.sessionTicket(ticket);
                    var peer = builder.build();
                    try {
                        KwikTransportPeer.configureClientTransportParameters(peer, version, tp -> configure(tp, limit));
                        peer.connect();
                        var channel = ready.poll(3, TimeUnit.SECONDS);
                        assertNotNull(channel);
                        checkDatagram(channel, peer, limit);
                        var stream = peer.createStream(true);
                        stream.getOutputStream().write(PAYLOAD);
                        stream.getOutputStream().flush();
                        grantRemainingCredit(peer, trace, limit);
                        assertArrayEquals(PAYLOAD, stream.getInputStream().readNBytes(PAYLOAD.length));
                        trace.handshake.verify(version, version, limit == 3, limit == 3, new byte[0]);
                        if (ticket == null) {
                            ticket = KwikTicketExchange.awaitTicket(peer);
                            assertEquals(86400, ticket.getTlsSessionTicket().getTicketLifeTime());
                        }
                    } finally {
                        peer.close();
                    }
                }
            } else {
                var trace = new Trace(false);
                var current = new AtomicInteger(9);
                var peers = new LinkedBlockingQueue<QuicConnection>();
                var streams = new LinkedBlockingQueue<QuicStream>();
                try (var udp = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.open(udp, version, tp -> configure(tp, current.get()), trace)) {
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                        public boolean enableDatagramExtension() {
                            return true;
                        }

                        public ApplicationProtocolConnection createConnection(String protocol, QuicConnection peer) {
                            peers.add(peer);
                            return new ApplicationProtocolConnection() {
                                public void acceptPeerInitiatedStream(QuicStream stream) {
                                    streams.add(stream);
                                }
                            };
                        }
                    });
                    server.start();
                    for (int limit : List.of(9, 3)) {
                        current.set(limit);
                        trace.handshake.clear();
                        trace.firstStream = new CompletableFuture<>();
                        var channel = (QuicChannel) manager.connectAsync(udp.getLocalSocketAddress(), init, settings).get(5, TimeUnit.SECONDS);
                        try {
                            var peer = peers.poll(3, TimeUnit.SECONDS);
                            assertNotNull(peer);
                            checkDatagram(channel, peer, limit);
                            var local = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                            var write = local.sendRawData(PAYLOAD);
                            grantRemainingCredit(peer, trace, limit);
                            write.get(3, TimeUnit.SECONDS);
                            var stream = streams.poll(3, TimeUnit.SECONDS);
                            assertNotNull(stream);
                            var request = stream.getInputStream().readNBytes(PAYLOAD.length);
                            assertArrayEquals(PAYLOAD, request);
                            stream.getOutputStream().write(request);
                            stream.getOutputStream().flush();
                            assertEquals("resumption-check", echo.poll(3, TimeUnit.SECONDS));
                            trace.handshake.verify(version, version, limit == 3, limit == 3, new byte[0]);
                            KwikTicketExchange.awaitClientTicket(settings, udp.getLocalPort());
                            QuicTlsTestSupport.assertTicketDatagramLimit(settings, udp.getLocalPort(), limit);
                        } finally {
                            channel.close().get(3, TimeUnit.SECONDS);
                        }
                    }
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void configure(TransportParameters parameters, int limit) {
        parameters.setMaxDatagramFrameSize(limit);
        if (limit == 3)
            parameters.setInitialMaxData(8);
    }

    private static void checkDatagram(QuicChannel channel, QuicConnection peer, int limit) throws Exception {
        var data = new LinkedBlockingQueue<byte[]>();
        peer.setDatagramHandler(data::add);
        assertEquals(limit, channel.getDatagramFrameSize());
        var dg = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
        if (limit == 3)
            assertThrows(ExecutionException.class, () -> dg.sendData(ByteBuf.wrap(new byte[7])).get(3, TimeUnit.SECONDS));
        byte[] expected = (limit == 9 ? "one-way" : "x").getBytes(US_ASCII);
        dg.sendData(ByteBuf.wrap(expected)).get(3, TimeUnit.SECONDS);
        assertArrayEquals(expected, data.poll(3, TimeUnit.SECONDS));
    }

    private static void grantRemainingCredit(QuicConnection peer, Trace trace, int limit) throws Exception {
        if (limit == 3) {
            var first = trace.firstStream.get(3, TimeUnit.SECONDS);
            assertEquals(0, first.getOffset());
            assertEquals(8, first.getLength());
            ((QuicConnectionImpl) peer).send(new MaxDataFrame(PAYLOAD.length), lost -> {
            }, true);
        }
    }

    private static final class Trace extends NullLogger {
        final    KwikTicketTrace                handshake;
        volatile CompletableFuture<StreamFrame> firstStream = new CompletableFuture<>();

        Trace(boolean client) {
            handshake = new KwikTicketTrace(client);
        }

        @Override
        public void sent(Instant when, List<QuicPacket> packets) {
            handshake.sent(when, packets);
        }

        @Override
        public void received(Instant when, int datagram, QuicPacket packet) {
            handshake.received(when, datagram, packet);
            for (var f : packet.getFrames())
                if (f instanceof StreamFrame s && s.getLength() > 0)
                    firstStream.complete(s);
        }
    }
}
