/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static net.hasor.neta.channel.transport.quic.real.ticket.KwikTicketExchange.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QuicKwikTicketIssuanceInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientResumesWithDistinctIssuersOfIdenticalTicketBytes(QuicVersion version) throws Exception {
        byte[] label = "same-ticket-name".getBytes(US_ASCII);
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false);
        var traces = List.of(new KwikTicketTrace(false), new KwikTicketTrace(false));
        try (var first = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var second = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var firstIssuer = new KwikTicketIssuer(label, 1).open(first, version, traces.get(0)); var secondIssuer = new KwikTicketIssuer(label, 1).open(second, version, traces.get(1))) {
            for (var issuer : List.of(firstIssuer, secondIssuer)) {
                issuer.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, peer) -> new ApplicationProtocolConnection() {
                });
                issuer.start();
            }
            var sockets = List.of(first, second);
            for (boolean resume : List.of(false, true)) {
                for (int i = 0; i < sockets.size(); i++) {
                    var trace = traces.get(i);
                    trace.clear();
                    var address = sockets.get(i).getLocalSocketAddress();
                    var channel = (QuicChannel) manager.connectAsync(address, ctx -> {
                    }, settings).get(5, TimeUnit.SECONDS);
                    try {
                        channel.ping(2000).get(3, TimeUnit.SECONDS);
                        var identity = trace.verify(version, version, resume, resume, new byte[0]);
                        if (resume)
                            assertArrayEquals(label, identity);
                        else
                            awaitClientTicket(settings, sockets.get(i).getLocalPort());
                    } finally {
                        channel.close().get(3, TimeUnit.SECONDS);
                    }
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientConsumesTwoTicketsFromOneHandshakeNewestFirst(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var settings = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
        var trace = new KwikTicketTrace(false);
        var issuer = new KwikTicketIssuer(null, 2);
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = issuer.open(socket, version, trace)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, peer) -> echoConnection(trace));
            server.start();
            var address = (InetSocketAddress) socket.getLocalSocketAddress();
            for (int index = 0; index < 4; index++) {
                trace.clear();
                var channel = exchange(manager, address, settings);
                try {
                    boolean resume = index == 1 || index == 2;
                    byte[] label = trace.verify(version, version, resume, resume, new byte[0]);
                    if (index == 0) {
                        awaitClientTickets(settings, address.getPort(), 2);
                        assertFalse(Arrays.equals(issuer.issued().get(0).getTicket(), issuer.issued().get(1).getTicket()));
                    }
                    if (resume)
                        assertArrayEquals(issuer.issued().get(2 - index).getTicket(), label);
                    assertEquals(Math.max(2 - index, 0), QuicTlsTestSupport.clientTicketCount(settings, address.getPort()));
                } finally {
                    channel.close().get(3, TimeUnit.SECONDS);
                }
            }
        } finally {
            manager.shutdown();
        }
    }
}
