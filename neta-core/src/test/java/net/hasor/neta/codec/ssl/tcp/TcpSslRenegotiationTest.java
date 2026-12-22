/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl.tcp;
import java.net.InetSocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.ssl.*;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class TcpSslRenegotiationTest {
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void eitherEndpointCanRenegotiateTls12(boolean clientInitiates) throws Exception {
        verifyConnection(SslProtocol.TLS_v1_2, clientInitiates);
    }

    @Test
    void rejectsRenegotiationOnTls13WithoutClosingTheConnection() throws Exception {
        verifyConnection(SslProtocol.TLS_v1_3, true);
    }

    private void verifyConnection(String protocol, boolean clientInitiates) throws Exception {
        BlockingQueue<SslHandshakeEvent> clientEvents = new LinkedBlockingQueue<>();
        BlockingQueue<SslHandshakeEvent> serverEvents = new LinkedBlockingQueue<>();
        BlockingQueue<String> replies = new LinkedBlockingQueue<>();
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("ssl", new SslDuplex(SoSslUtils.sslConfig(protocol)));
            ctx.addLastDecoder("line", new LineBasedFrameHandler(256));
            ctx.addLast("string", new StringDuplex());
        };

        try (NetManager neta = new NetManager()) {
            neta.subscribeEvent(payload -> payload.getEvent().getEventType() == SslHandshakeEvent.class, payload -> {
                SslHandshakeEvent event = (SslHandshakeEvent) payload.getEvent().getData();
                (event.context().isClient() ? clientEvents : serverEvents).add(event);
            });
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String line) {
                    replies.add(line);
                }
            });

            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
            NetChannel client = neta.connectSync(listener.getLocalAddr(), initializer, TcpProvider.newConfig());
            SslHandshakeEvent clientInitial = expectHandshake(clientEvents, true);
            SslHandshakeEvent serverInitial = expectHandshake(serverEvents, true);
            assertSame(client, clientInitial.context().getChannel());

            client.sendData("before\n").get(5, TimeUnit.SECONDS);
            assertEquals("before", replies.poll(5, TimeUnit.SECONDS));

            SslContext initiator = (clientInitiates ? clientInitial : serverInitial).context();
            if (StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_2, protocol)) {
                initiator.renegotiate();
                assertSame(clientInitial.context(), expectHandshake(clientEvents, false).context());
                assertSame(serverInitial.context(), expectHandshake(serverEvents, false).context());
            } else {
                assertThrows(UnsupportedOperationException.class, initiator::renegotiate);
            }

            ((NetChannel) serverInitial.context().getChannel()).sendData("after\n").get(5, TimeUnit.SECONDS);
            assertEquals("after", replies.poll(5, TimeUnit.SECONDS));
            assertTrue(clientInitial.context().isReady());
            assertTrue(serverInitial.context().isReady());
            assertTrue(clientEvents.isEmpty());
            assertTrue(serverEvents.isEmpty());
        }
    }

    private SslHandshakeEvent expectHandshake(BlockingQueue<SslHandshakeEvent> events, boolean initial) throws InterruptedException {
        SslHandshakeEvent start = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(start, "Missing handshake START");
        assertTrue(start.isStart());
        assertEquals(initial, start.isInitial());

        SslHandshakeEvent complete = events.poll(5, TimeUnit.SECONDS);
        assertNotNull(complete, "Missing handshake COMPLETE");
        assertTrue(complete.isComplete());
        assertEquals(initial, complete.isInitial());
        assertSame(start.context(), complete.context());
        return complete;
    }
}
