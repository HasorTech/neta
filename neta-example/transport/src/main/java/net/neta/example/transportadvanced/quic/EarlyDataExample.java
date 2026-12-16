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
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 第一次连接取得票据。重连时尝试发送可重放的查询，分别观察服务端接受和拒绝早期数据的结果。
 *
 * <pre>{@code
 * ticket -> reconnect -> accept -> 0-RTT
 *                     -> reject -> 1-RTT
 * }</pre>
 */
public class EarlyDataExample {
    public static void main(String[] args) throws Exception {
        connect(true);
        connect(false);
    }

    private static void connect(boolean accept) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var decisions = new LinkedBlockingQueue<Boolean>();
            QuicSoConfig local = config(true).setStreamMode(QuicChannelMode.CHANNEL);
            local.setTicketPolicy(new QuicTicketPolicy() {
                @Override
                public QuicTicketDecision decideTicket(QuicTicketContext context) {
                    // 两种情况都先签发允许尝试 0-RTT 的票据。
                    return QuicTicketDecision.ALLOW;
                }

                @Override
                public boolean acceptRemoteTicket(QuicTicketContext context, Optional<byte[]> snapshot) {
                    decisions.offer(accept);
                    return accept;
                }
            });

            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        ByteBuf bytes = message.content();
                        String text = bytes.readString(bytes.readableBytes(), StandardCharsets.US_ASCII);
                        inbox.offer(text + (message.is0RTT() ? " 0-RTT" : " 1-RTT"));
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, local);
            QuicSoConfig settings = config(false).setStreamMode(QuicChannelMode.CHANNEL);
            QuicChannel first = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, settings);
            first.ping(5000).get(6, TimeUnit.SECONDS);
            first.close().get(5, TimeUnit.SECONDS);

            // 重用客户端配置及目标地址。早期数据可能被重放，只发送可安全重复的查询。
            settings.setEarlyData(QuicEarlyData.bidirectional("query".getBytes(StandardCharsets.US_ASCII)).fin());
            client.connectSync(listener.getLocalAddr(), pip -> {
            }, settings);
            Boolean decision = decisions.poll(5, TimeUnit.SECONDS);
            String result = inbox.poll(5, TimeUnit.SECONDS);
            System.out.printf("服务端接受早期数据=%s，实际收到 %s%n", decision, result);
            if (decision == null || !StringUtils.equals(accept ? "query 0-RTT" : "query 1-RTT", result)) {
                throw new IOException("票据决策与实际交付不符");
            }
        }
    }

    private static QuicSoConfig config(boolean server) throws Exception {
        QuicSoConfig config = QuicProvider.newConfig();
        SslConfig ssl = new SslConfig();
        ssl.setAppProtocol(new String[] { "neta-echo" });
        if (server) {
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
