/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicSessionTicket;
import tech.kwik.core.QuicStream;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

public final class KwikTicketExchange {
    public static final String PAYLOAD = "version-ticket";

    private KwikTicketExchange() {
    }

    public static QuicSessionTicket awaitTicket(QuicClientConnection peer) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (peer.getNewSessionTickets().isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        var tickets = peer.getNewSessionTickets();
        assertFalse(tickets.isEmpty());
        return tickets.get(0);
    }

    public static void awaitClientTicket(QuicSoConfig settings, int port) throws Exception {
        awaitClientTickets(settings, port, 1);
    }

    static void awaitClientTickets(QuicSoConfig settings, int port, int count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (QuicTlsTestSupport.clientTicketCount(settings, port) < count && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(QuicTlsTestSupport.clientTicketCount(settings, port) >= count);
    }

    public static ApplicationProtocolConnection echoConnection(KwikTicketTrace trace) {
        return new ApplicationProtocolConnection() {
            @Override
            public void acceptPeerInitiatedStream(QuicStream stream) {
                try {
                    var payload = stream.getInputStream().readNBytes(PAYLOAD.length() + 1);
                    stream.getOutputStream().write(payload);
                    stream.getOutputStream().flush();
                } catch (IOException failure) {
                    trace.failExchange(failure);
                }
            }
        };
    }

    public static QuicChannel exchange(NetManager manager, InetSocketAddress address, QuicSoConfig settings) throws Exception {
        var received = new CompletableFuture<String>();
        var channel = (QuicChannel) manager.connectAsync(address, ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> received.complete((String) event.getData()));
            }
        }, settings).get(6, TimeUnit.SECONDS);
        channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS).sendData(PAYLOAD + "\n").get(3, TimeUnit.SECONDS);
        assertEquals(PAYLOAD, received.get(3, TimeUnit.SECONDS));
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        return channel;
    }

}
