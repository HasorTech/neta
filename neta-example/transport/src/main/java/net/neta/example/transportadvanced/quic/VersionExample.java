/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 用 QUIC v1 和 v2 各建立一条连接，分别完成握手和 PING。两者均使用 TLS 1.3。
 *
 * <pre>{@code
 * QUIC v1 + TLS 1.3 -> PING -> ACK
 * QUIC v2 + TLS 1.3 -> PING -> ACK
 * }</pre>
 */
public class VersionExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            for (QuicVersion version : List.of(QuicVersion.V1, QuicVersion.V2)) {
                QuicSoConfig local = config(true).setQuicVersion(version);
                QuicSoConfig remote = config(false).setQuicVersion(version);
                NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
                }, local);
                QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
                }, remote);
                long rtt = connection.ping(5000).get(6, TimeUnit.SECONDS);
                System.out.printf("配置 QUIC %s，握手 %s，PING RTT=%d ms%n", version == QuicVersion.V1 ? "v1" : "v2", connection.getSslContext().getProtocol(), rtt);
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
