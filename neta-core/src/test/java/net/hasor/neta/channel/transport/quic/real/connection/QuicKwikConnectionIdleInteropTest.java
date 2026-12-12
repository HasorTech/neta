/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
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
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnectionConfig;
import tech.kwik.core.server.ServerConnector;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikConnectionIdleInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1,false", "true,V2,false", "false,V1,false", "false,V2,false", "true,V1,true", "true,V2,true", "false,V1,true", "false,V2,true" })
    void negotiatedIdleExpiryReleasesConnection(boolean netaServer, QuicVersion version, boolean probe) throws Exception {
        var ready = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM).setTpMaxIdleTimeout(10000);
        var receivedEcho = new CompletableFuture<String>();
        byte[] message = "idle-check\n".getBytes(US_ASCII);
        ProtoInitializer echo = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String data) {
                        if (netaServer)
                            stream.sendData(data + "\n");
                        else
                            receivedEcho.complete(data);
                    }
                });
            }
        };
        var manager = new NetManager();
        try (var socket = new SilentSocket()) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                NetListen listener = null;
                QuicConnection peer;
                QuicChannel channel;
                int timeout = netaServer ? 500 : 250;
                if (netaServer) {
                    listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), echo, settings);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).maxIdleTimeout(Duration.ofMillis(timeout)).socketFactory(dst -> socket).build();
                    client.connect();
                    peer = client;
                    channel = ready.get(3, TimeUnit.SECONDS);
                    assertTrue(QuicCleanupPeerSupport.hasConnectionRoutes(listener));
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    var limits = ServerConnectionConfig.builder().maxIdleTimeout(timeout).retryRequired(false).maxBidirectionalStreamBufferSize(1_000_000).maxUnidirectionalStreamBufferSize(1_000_000).maxConnectionBufferSize(10_000_000).maxOpenPeerInitiatedBidirectionalStreams(100).maxOpenPeerInitiatedUnidirectionalStreams(10).build();
                    server = KwikEndpoints.serverBuilder(socket, version, new NullLogger()).withConfiguration(limits).build();
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        accepted.complete(connection);
                        return new ApplicationProtocolConnection() {
                            @Override
                            public void acceptPeerInitiatedStream(QuicStream stream) {
                                try {
                                    stream.getOutputStream().write(stream.getInputStream().readNBytes(message.length));
                                    stream.getOutputStream().flush();
                                } catch (IOException e) {
                                    receivedEcho.completeExceptionally(e);
                                }
                            }
                        };
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), echo, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(3, TimeUnit.SECONDS);
                }
                assertEquals(version, peer.getQuicVersion());
                if (netaServer) {
                    var stream = peer.createStream(true);
                    stream.getOutputStream().write(message);
                    stream.getOutputStream().flush();
                    assertArrayEquals(message, stream.getInputStream().readNBytes(message.length));
                } else {
                    channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS).sendData("idle-check\n").get(3, TimeUnit.SECONDS);
                    assertEquals("idle-check", receivedEcho.get(3, TimeUnit.SECONDS));
                }
                var closed = new CompletableFuture<Void>();
                channel.onClose(c -> closed.complete(null));
                socket.silent = true;
                var ping = probe ? channel.ping() : null;
                closed.get(4, TimeUnit.SECONDS);
                assertTrue(channel.isClose());
                assertFalse(QuicPathTestSupport.hasApplicationAckHistory(channel));
                assertFalse(QuicPathTestSupport.hasActivePeerCid(channel));
                if (listener != null)
                    assertFalse(QuicCleanupPeerSupport.hasConnectionRoutes(listener));
                if (ping != null) {
                    assertTrue(ping.isDone());
                    assertThrows(ExecutionException.class, () -> ping.get(1, TimeUnit.SECONDS));
                    Thread.sleep(50);
                    int received = socket.received.get();
                    assertTrue(received > 0);
                    Thread.sleep(350);
                    assertEquals(received, socket.received.get());
                }
            } finally {
                if (client != null)
                    client.close();
                if (server != null)
                    KwikEndpoints.closeTestServer(server);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class SilentSocket extends DatagramSocket {
        volatile boolean       silent;
        final    AtomicInteger received = new AtomicInteger();

        SilentSocket() throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            if (!silent)
                super.send(packet);
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            super.receive(packet);
            if (silent)
                received.incrementAndGet();
        }
    }
}
