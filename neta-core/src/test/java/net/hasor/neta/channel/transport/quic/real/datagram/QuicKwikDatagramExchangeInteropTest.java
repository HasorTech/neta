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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.ServerConnector;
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
        exchangeWithKwikServer(version, 0);
    }

    @Test
    void slowKwikDrainDoesNotBlockDatagramCleanup() throws Exception {
        // Kwik 在 3 倍 PTO 后注销连接。让这个等待超过用例的 20 秒限时，无需修改系统时钟。
        exchangeWithKwikServer(QuicConnection.QuicVersion.V1, 11_000);
    }

    private void exchangeWithKwikServer(QuicConnection.QuicVersion version, int minClosePtoMillis) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        try (var manager = new NetManager(); var socket = new DatagramSocket(address)) {
            var server = server(socket, version);
            try (AutoCloseable cleanup = () -> closeTestServer(server)) {
                var peer = new CompletableFuture<QuicConnection>();
                var request = startEchoServer(server, peer);
                var response = new CompletableFuture<byte[]>();
                var settings = config(version, false).setTpInitialDatagramFrameMaxData(1200);
                var connected = manager.connectAsync(socket.getLocalSocketAddress(), datagrams(response, false), settings);
                var channel = (QuicChannel) connected.get(6, TimeUnit.SECONDS);
                assertTrue(channel.isSupportDatagram());

                var datagram = channel.openDatagramChannel().get(5, TimeUnit.SECONDS);
                datagram.sendData(ByteBuf.wrap(REQUEST)).get(5, TimeUnit.SECONDS);
                assertArrayEquals(REQUEST, request.get(5, TimeUnit.SECONDS));
                assertArrayEquals(RESPONSE, response.get(5, TimeUnit.SECONDS));

                // 只在收发校验完成后放大对端的 PTO，保持握手和数据报传输条件不变。
                if (minClosePtoMillis > 0) {
                    var connection = (QuicConnectionImpl) peer.get(1, TimeUnit.SECONDS);
                    var sender = KwikConnectionTestAccess.sender(connection);
                    sender.setReceiverMaxAckDelay(minClosePtoMillis);
                    assertTrue(sender.getPto() >= minClosePtoMillis);
                }
            }
            assertTrue(socket.isClosed(), "Kwik must release its UDP socket before cleanup returns");
        }
    }

    private static CompletableFuture<byte[]> startEchoServer(ServerConnector server, CompletableFuture<QuicConnection> peer) {
        var request = new CompletableFuture<byte[]>();
        server.registerApplicationProtocol(ALPN, new ApplicationProtocolConnectionFactory() {
            @Override
            public boolean enableDatagramExtension() {
                return true;
            }

            @Override
            public ApplicationProtocolConnection createConnection(String protocol, QuicConnection connection) {
                peer.complete(connection);
                connection.setDatagramHandler(data -> {
                    connection.sendDatagram(RESPONSE);
                    request.complete(data);
                });
                return new ApplicationProtocolConnection() {
                };
            }
        });
        server.start();
        return request;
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
