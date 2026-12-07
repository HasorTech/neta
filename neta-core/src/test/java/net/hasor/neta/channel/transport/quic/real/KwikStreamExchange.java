/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.server.ServerConnectionConfig;
import tech.kwik.core.server.ServerConnector;

public final class KwikStreamExchange {
    private KwikStreamExchange() {
    }

    public static ProtoInitializer echo() {
        return ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String data)
                        stream.sendData(data + "\n");
                });
            }
        };
    }

    @FunctionalInterface
    public interface Check<T extends KwikApplicationPacketTrace> {
        void run(QuicChannel channel, QuicConnectionImpl peer, T trace) throws Exception;
    }

    public static <T extends KwikApplicationPacketTrace> void run(boolean netaServer, QuicVersion version, QuicChannelMode mode, Consumer<TransportParameters> configure, Consumer<QuicSoConfig> configureNeta, ProtoInitializer initializer, T trace, Check<T> check) throws Exception {
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            run(netaServer, version, mode, configure, configureNeta, initializer, socket, trace, check);
        }
    }

    public static <T extends KwikApplicationPacketTrace> void run(boolean netaServer, QuicVersion version, QuicChannelMode mode, ProtoInitializer initializer, T trace, Check<T> check) throws Exception {
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            run(netaServer, version, mode, initializer, socket, trace, check);
        }
    }

    public static <T extends KwikApplicationPacketTrace> void run(boolean netaServer, QuicVersion version, QuicChannelMode mode, ProtoInitializer initializer, DatagramSocket socket, T trace, Check<T> check) throws Exception {
        run(netaServer, version, mode, null, config -> {
        }, initializer, socket, trace, check);
    }

    public static <T extends KwikApplicationPacketTrace> void run(boolean netaServer, QuicVersion version, QuicChannelMode mode, Consumer<TransportParameters> configure, Consumer<QuicSoConfig> configureNeta, ProtoInitializer initializer, DatagramSocket socket, T trace, Check<T> check) throws Exception {
        var ready = new CompletableFuture<QuicChannel>();
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(mode);
        configureNeta.accept(settings);
        var manager = new NetManager();
        try {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnection peer;
                QuicChannel channel;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, settings);
                    KwikEndpoints.onConnection(listener, ready::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    if (configure != null)
                        KwikTransportPeer.configureClientTransportParameters(client, version, configure);
                    client.connect();
                    peer = client;
                    channel = ready.get(5, TimeUnit.SECONDS);
                } else {
                    var accepted = new CompletableFuture<QuicConnection>();
                    if (configure == null) {
                        var limits = ServerConnectionConfig.builder().retryRequired(false).maxBidirectionalStreamBufferSize(1_000_000).maxUnidirectionalStreamBufferSize(1_000_000).maxConnectionBufferSize(10_000_000).maxOpenPeerInitiatedBidirectionalStreams(100).maxOpenPeerInitiatedUnidirectionalStreams(10).build();
                        server = KwikEndpoints.serverBuilder(socket, version, trace).withConfiguration(limits).withHandshakeTimeout(Duration.ofSeconds(10)).build();
                    } else {
                        server = KwikTransportPeer.open(socket, version, configure, trace);
                    }
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (protocol, connection) -> {
                        accepted.complete(connection);
                        // Individual checks install the stream receiver. Kwik must not overwrite it after this factory returns.
                        return null;
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                check.run(channel, (QuicConnectionImpl) peer, trace);
                channel.close().get(3, TimeUnit.SECONDS);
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

}
