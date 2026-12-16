/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 连接层发出 PING 并等待确认，观察这一次的 RTT 和连接平滑 RTT。回环耗时可能小于一毫秒。
 *
 * <pre>{@code
 * client -> PING -> server
 * client <- ACK  <- server
 * }</pre>
 */
public class PingExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = startServer(server);
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), initializer(), config(false));

            long elapsed = connection.ping(5000).get(6, TimeUnit.SECONDS);
            System.out.printf("PING RTT=%d ms  平滑 RTT=%d ms%n", elapsed, connection.getQuicMonitor().getSmoothedRttMs());
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config(true));
    }

    public static ProtoInitializer initializer() {
        // PING 和 ACK 由 QUIC 处理，无需装配应用层的回显节点。
        return pip -> {
        };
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