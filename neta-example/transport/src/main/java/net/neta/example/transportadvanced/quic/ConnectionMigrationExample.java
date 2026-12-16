/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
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
 * 客户端切换本地 UDP 端口。比较服务端观察到的地址，核对原连接和原流仍然可用。
 *
 * <pre>{@code
 * port A -> stream X -> peer
 * port B -> stream X -> peer
 * }</pre>
 */
public class ConnectionMigrationExample {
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

            QuicStreamChannel stream = connection.newBidiStreamSync();
            stream.sendRawData(new byte[] { 'A' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel before = incoming.poll(5, TimeUnit.SECONDS);
            if (before == null) {
                throw new IOException("旧路径未收到数据");
            }
            SocketAddress oldAddress = before.getParent().getRemoteAddr();
            connection.ping(5000).get(6, TimeUnit.SECONDS);

            long rtt = connection.migrate().get(5, TimeUnit.SECONDS);
            stream.sendRawData(new byte[] { 'B' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel after = incoming.poll(5, TimeUnit.SECONDS);
            SocketAddress newAddress = before.getParent().getRemoteAddr();
            System.out.printf("服务端观察到 %s -> %s，路径 RTT=%d ms%n", oldAddress, newAddress, rtt);
            if (before != after || oldAddress.equals(newAddress)) {
                throw new IOException("未能在新路径上复用原流");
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
