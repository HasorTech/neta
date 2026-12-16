/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 同一连接建立两条双向流，按 B 的流 ID 取回原通道，并通过它发送。
 *
 * <pre>{@code
 * connection -> [A, B] -> findStream(B) -> peer
 * }</pre>
 */
public class StreamLookupExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var incoming = new LinkedBlockingQueue<QuicStreamChannel>();
            server.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        System.out.printf("收到 stream=%d data=%s%n", message.streamId(), message.content().readString(message.content().readableBytes(), StandardCharsets.US_ASCII));
                        incoming.offer((QuicStreamChannel) payload.getSource());
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false));

            QuicStreamChannel a = connection.newBidiStreamSync();
            QuicStreamChannel b = connection.newBidiStreamSync();
            System.out.println("活动流 " + connection.getOpenStreams());
            QuicStreamChannel target = connection.findStream(b.getStreamId());
            if (target != b || !connection.getOpenStreams().contains(a.getStreamId())) {
                throw new IOException("未找到原流");
            }
            target.sendRawData(new byte[] { 'B' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel received = incoming.poll(5, TimeUnit.SECONDS);
            if (received == null || received.getStreamId() != b.getStreamId()) {
                throw new IOException("消息没有到达 B");
            }
        }
    }

    private static QuicSoConfig config(boolean server) throws Exception {
        QuicSoConfig config = QuicProvider.newConfig();
        SslConfig ssl = new SslConfig();
        ssl.setAppProtocol(new String[] { "neta-echo" });
        if (server) {
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            ssl.setAuthType(SslAuthKeyType.PEM);
            ssl.setPemCertChain("ssl/server.crt");
            ssl.setPemPrivate("ssl/server.pem");
        } else {
            KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
            trust.load(null, null);
            try (InputStream ca = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
                trust.setCertificateEntry("ca", SslUtils.toX509Certificates(ca)[0]);
            }
            ssl.setKeyStore(trust);
        }
        config.setSslConfig(ssl);
        return config;
    }
}
