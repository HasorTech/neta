/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.datagram;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicDatagramChannel;
import net.hasor.neta.channel.transport.quic.QuicDatagramMessage;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import static net.hasor.neta.channel.transport.quic.real.KwikEndpoints.*;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class QuicKwikDatagramExchangeInteropTest {
    private static final byte[] REQUEST  = "request".getBytes(StandardCharsets.UTF_8);
    private static final byte[] RESPONSE = "response".getBytes(StandardCharsets.UTF_8);

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void kwikClientExchangesDatagrams(QuicConnection.QuicVersion version) throws Exception {
        var manager = new NetManager();
        try {
            var request = new CompletableFuture<byte[]>();
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), datagrams(request, true), config(version, true).setTpInitialDatagramFrameMaxData(1200));
            var peer = client(listener.getListenPort(), version).enableDatagramExtension().build();
            try {
                peer.connect();
                assertTrue(peer.isDatagramExtensionEnabled());
                var response = new CompletableFuture<byte[]>();
                peer.setDatagramHandler(response::complete);
                peer.sendDatagram(REQUEST);
                assertArrayEquals(REQUEST, request.get(5, TimeUnit.SECONDS));
                assertArrayEquals(RESPONSE, response.get(5, TimeUnit.SECONDS));
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void netaClientExchangesDatagrams(QuicConnection.QuicVersion version) throws Exception {
        var manager = new NetManager();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = server(socket, version)) {
            var request = new CompletableFuture<byte[]>();
            server.registerApplicationProtocol(ALPN, new ApplicationProtocolConnectionFactory() {
                @Override
                public boolean enableDatagramExtension() {
                    return true;
                }

                @Override
                public ApplicationProtocolConnection createConnection(String protocol, QuicConnection connection) {
                    connection.setDatagramHandler(data -> {
                        connection.sendDatagram(RESPONSE);
                        request.complete(data);
                    });
                    return new ApplicationProtocolConnection() {
                    };
                }
            });
            server.start();
            var response = new CompletableFuture<byte[]>();
            var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), datagrams(response, false), config(version, false).setTpInitialDatagramFrameMaxData(1200)).get(6, TimeUnit.SECONDS);
            assertTrue(channel.isSupportDatagram());
            var datagram = channel.openDatagramChannel().get(5, TimeUnit.SECONDS);
            datagram.sendData(ByteBuf.wrap(REQUEST)).get(5, TimeUnit.SECONDS);
            assertArrayEquals(REQUEST, request.get(5, TimeUnit.SECONDS));
            assertArrayEquals(RESPONSE, response.get(5, TimeUnit.SECONDS));
        } finally {
            manager.shutdown();
        }
    }

    private static ProtoInitializer datagrams(CompletableFuture<byte[]> received, boolean reply) {
        return ctx -> {
            if (ctx.getChannel() instanceof QuicDatagramChannel channel) {
                channel.subscribe(event -> {
                    if (!event.isSuccess()) {
                        received.completeExceptionally(event.getError());
                        return;
                    }
                    var payload = (QuicDatagramMessage) event.getData();
                    try {
                        received.complete(payload.content().asByteArray());
                        if (reply) {
                            channel.sendData(ByteBuf.wrap(RESPONSE));
                        }
                    } finally {
                        payload.release();
                    }
                });
            }
        };
    }
}
