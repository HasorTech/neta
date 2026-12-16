/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 服务端最初只允许创建一条双向流。第二次开流失败后，服务端增加一个名额，客户端再试。
 *
 * <pre>{@code
 * limit=1 -> A -> B blocked
 * MAX_STREAMS(2) -> B opens
 * }</pre>
 */
public class StreamLimitExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true).setTpInitialMaxStreamsBidi(1));
            var peers = new LinkedBlockingQueue<QuicChannel>();
            // onAccept 也会通知子流，这里只取父连接。
            listener.onAccept(channel -> {
                if (channel instanceof QuicChannel peer) {
                    peers.offer(peer);
                }
            });
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false));

            QuicChannel peer = peers.poll(5, TimeUnit.SECONDS);
            if (peer == null) {
                throw new IOException("未接入 QUIC 连接");
            }
            QuicStreamChannel a = connection.newBidiStreamSync();
            System.out.printf("额度=%d，已创建流 %d%n", connection.getBidiMaxStreams(), a.getStreamId());
            try {
                connection.newBidiStreamAsync();
                throw new IOException("超出额度仍可开流");
            } catch (IllegalStateException exhausted) {
                System.out.println("开流受限 " + exhausted.getMessage());
            }

            peer.upgradeBidiStreams(1).get(5, TimeUnit.SECONDS);
            peer.ping(5000).get(6, TimeUnit.SECONDS);
            QuicStreamChannel b = connection.newBidiStreamSync();
            if (connection.getBidiMaxStreams() != 2 || b.getStreamId() == a.getStreamId()) {
                throw new IOException("新额度未生效");
            }
            System.out.printf("额度=%d，新建流 %d%n", connection.getBidiMaxStreams(), b.getStreamId());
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
