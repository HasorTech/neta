/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicCleanupPeerSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicCleanupInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1", "true,V2", "false,V1", "false,V2" })
    void listenerFailureDoesNotPreventCleanup(boolean netaServer, QuicVersion version) throws Exception {
        var connected = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        var echoed = new CompletableFuture<String>();
        var echoSent = new CompletableFuture<Void>();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder(new LineBasedFrameHandler());
                context.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() != null) {
                        echoed.complete((String) event.getData());
                    }
                });
            }
        };

        var manager = new NetManager();
        QuicClientConnection client = null;
        ServerConnector server = null;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            try {
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).build();
                    client.setPeerInitiatedStreamCallback(stream -> echo(stream, echoSent));
                    client.connect();
                    channel = connected.get(8, TimeUnit.SECONDS);
                } else {
                    server = KwikEndpoints.server(socket, version);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                        @Override
                        public void acceptPeerInitiatedStream(QuicStream stream) {
                            echo(stream, echoSent);
                        }
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, settings).get(8, TimeUnit.SECONDS);
                }
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                stream.sendData("cleanup-check\n").get(3, TimeUnit.SECONDS);
                echoSent.get(5, TimeUnit.SECONDS);
                assertEquals("cleanup-check", echoed.get(5, TimeUnit.SECONDS));
                QuicCleanupPeerSupport.closeWithThrowingWriterListener(channel);
            } finally {
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    server.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void echo(QuicStream stream, CompletableFuture<Void> result) {
        try {
            byte[] message = stream.getInputStream().readNBytes("cleanup-check\n".getBytes(StandardCharsets.US_ASCII).length);
            stream.getOutputStream().write(message);
            stream.getOutputStream().flush();
            result.complete(null);
        } catch (IOException failure) {
            result.completeExceptionally(failure);
        }
    }
}
