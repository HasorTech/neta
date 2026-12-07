/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikInitialToken;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.NewTokenFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketExchange.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QuicKwikVersionTicketInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void clientAcceptsOfferedAlpnChangeOnPskResumption(QuicVersion version, boolean removePreviousAlpn) throws Exception {
        String alternate = "neta-quic-alt";
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        settings.getSslConfig().setAppProtocol(new String[] { KwikEndpoints.ALPN, alternate });
        var protocols = new LinkedBlockingQueue<String>();
        var trace = new KwikTicketTrace(false);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.server(socket, version, trace)) {
            ApplicationProtocolConnectionFactory echo = (protocol, peer) -> {
                protocols.add(protocol);
                return echoConnection(trace);
            };
            server.registerApplicationProtocol(KwikEndpoints.ALPN, echo);
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            for (int index = 0; index < (removePreviousAlpn ? 3 : 2); index++) {
                String expected = index == 1 ? alternate : KwikEndpoints.ALPN;
                if (index > 0 && removePreviousAlpn)
                    settings.getSslConfig().setAppProtocol(new String[] { expected });
                trace.clear();
                var channel = exchange(manager, address, settings);
                try {
                    assertEquals(expected, channel.getSslContext().getApplicationProtocol());
                    assertEquals(expected, protocols.poll(3, TimeUnit.SECONDS));
                    boolean resume = index == (removePreviousAlpn ? 2 : 1);
                    trace.verify(version, version, resume, resume, new byte[0]);
                    if (index == 0) {
                        awaitClientTicket(settings, address.getPort());
                        server.registerApplicationProtocol(alternate, echo);
                        // Kwik selects in registration order. Keep its TLS ticket store while changing preference.
                        assertTrue(server.getRegisteredApplicationProtocols().remove(KwikEndpoints.ALPN));
                        server.registerApplicationProtocol(KwikEndpoints.ALPN, echo);
                    }
                } finally {
                    channel.close().get(3, TimeUnit.SECONDS);
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,V1,V1", "V2,V2,V2", "V1,V1,V2", "V2,V2,V1", "V1,V2,V2", "V2,V1,V1", "V1,V2,V1", "V2,V1,V2" })
    void clientOffersTicketsAndTokensOnlyForTheirNegotiatedVersion(QuicVersion original, QuicVersion issuing, QuicVersion second) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(original, false).setStreamMode(QuicChannelMode.STREAM);
        var expected = new AtomicReference<>(Version.of(issuing));
        var trace = new KwikTicketTrace(false);
        try (var udp = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikTransportPeer.openPreferredVersions(udp, expected::get, trace, false)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                @Override
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        byte[] request = stream.getInputStream().readNBytes(PAYLOAD.length() + 1);
                        var version = peer.getQuicVersion();
                        ((QuicConnectionImpl) peer).send(new NewTokenFrame(token(version)), frame -> {
                        }, true);
                        stream.getOutputStream().write(request);
                        stream.getOutputStream().flush();
                    } catch (IOException failure) {
                        trace.failExchange(failure);
                    }
                }
            });
            server.start();
            var address = (InetSocketAddress) udp.getLocalSocketAddress();
            var first = exchange(manager, address, settings);
            try {
                trace.verify(original, issuing, false, false, new byte[0]);
                assertArrayEquals(token(issuing), trace.awaitAddressToken());
                awaitClientTicket(settings, address.getPort());
            } finally {
                first.close().get(4, TimeUnit.SECONDS);
            }
            trace.clear();
            expected.set(Version.of(second));
            settings.setQuicVersion(second == QuicVersion.V1 ? net.hasor.neta.channel.transport.quic.QuicVersion.V1 : net.hasor.neta.channel.transport.quic.QuicVersion.V2);
            var resumed = exchange(manager, address, settings);
            try {
                boolean sameVersion = issuing == second;
                trace.verify(second, second, sameVersion, sameVersion, sameVersion ? token(issuing) : new byte[0]);
                assertArrayEquals(token(second), trace.awaitAddressToken());
            } finally {
                resumed.close().get(4, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,V1,V1", "V2,V2,V2", "V1,V1,V2", "V2,V2,V1", "V1,V2,V2", "V2,V1,V1", "V1,V2,V1", "V2,V1,V2" })
    void serverRejectsTicketsIssuedForAnotherVersion(QuicVersion original, QuicVersion issuing, QuicVersion second) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(issuing, true).setStreamMode(QuicChannelMode.STREAM);
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            var fullTrace = new KwikTicketTrace(true);
            var first = KwikEndpoints.client(listener.getListenPort(), original).preferredVersion(issuing).logger(fullTrace).build();
            QuicSessionTicket ticket;
            byte[] firstToken;
            try {
                var offered = original == issuing ? List.of(Version.of(original)) : List.of(Version.of(original), Version.of(issuing));
                KwikTransportPeer.configureClientTransportParameters(first, original, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(Version.of(original), offered)));
                first.connect();
                assertEquals(issuing, first.getQuicVersion());
                assertEcho(first);
                fullTrace.verify(original, issuing, false, false, new byte[0]);
                firstToken = fullTrace.awaitAddressToken();
                assertNotNull(firstToken);
                ticket = KwikTicketExchange.awaitTicket(first);
            } finally {
                first.close();
            }

            var repeatTrace = new KwikTicketTrace(true);
            boolean sameVersion = issuing == second;
            var builder = KwikEndpoints.client(listener.getListenPort(), second).logger(repeatTrace).sessionTicket(ticket);
            if (sameVersion) {
                var token = new KwikInitialToken(Version.of(second), firstToken);
                builder.socketFactory(destination -> new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)) {
                    @Override
                    public void send(DatagramPacket datagram) throws IOException {
                        super.send(token.apply(datagram, false, repeatTrace::rememberClientHello));
                    }
                });
            }
            var peer = builder.build();
            try {
                KwikTransportPeer.configureClientTransportParameters(peer, second, parameters -> parameters.setVersionInformation(new TransportParameters.VersionInformation(Version.of(second), List.of(Version.of(second)))));
                peer.connect();
                assertEquals(second, peer.getQuicVersion());
                assertEcho(peer);
                repeatTrace.verify(second, second, true, sameVersion, sameVersion ? firstToken : new byte[0]);
                assertEquals(QuicClientConnectionImpl.EarlyDataStatus.None, ((QuicClientConnectionImpl) peer).getEarlyDataStatus());
                byte[] secondToken = repeatTrace.awaitAddressToken();
                assertNotNull(secondToken);
                assertEquals(46, firstToken.length);
                assertEquals(46, secondToken.length);
                assertFalse(Arrays.equals(firstToken, secondToken));
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertEcho(QuicClientConnection peer) throws IOException {
        var stream = peer.createStream(true);
        byte[] bytes = (PAYLOAD + "\n").getBytes(US_ASCII);
        stream.getOutputStream().write(bytes);
        stream.getOutputStream().flush();
        assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
    }

    private static byte[] token(QuicVersion version) {
        return ByteBuffer.allocate(18).put("address-token-".getBytes(US_ASCII)).put(Version.of(version).getBytes()).array();
    }

}
