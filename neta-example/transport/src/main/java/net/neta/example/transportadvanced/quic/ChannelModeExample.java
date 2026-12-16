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
import java.util.Arrays;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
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
 * CHANNEL 模式下由父连接直接收发，应用为每条消息指定流 ID，无需创建子通道。
 *
 * <pre>{@code
 * stream A -> parent -> A
 * stream B -> parent -> B
 * }</pre>
 */
public class ChannelModeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        ByteBuf bytes = message.content();
                        System.out.printf("父连接 %d 收到 stream=%d fin=%s%n", payload.getSource().getChannelId(), message.streamId(), message.isFin());
                        if (payload.getSource() instanceof QuicChannel && message.isFin()) {
                            inbox.offer(message.streamId() + "=" + bytes.readString(bytes.readableBytes(), StandardCharsets.US_ASCII));
                        }
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true).setStreamMode(QuicChannelMode.CHANNEL));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false).setStreamMode(QuicChannelMode.CHANNEL));

            long a = connection.allocateBidiStreamId();
            long b = connection.allocateBidiStreamId();
            connection.sendData(QuicMessage.of(a, ByteBuf.wrap(new byte[] { 'A' }), true)).get(5, TimeUnit.SECONDS);
            connection.sendData(QuicMessage.of(b, ByteBuf.wrap(new byte[] { 'B' }), true)).get(5, TimeUnit.SECONDS);

            // 不同流之间没有到达顺序保证。
            var received = Arrays.asList(inbox.poll(5, TimeUnit.SECONDS), inbox.poll(5, TimeUnit.SECONDS));
            if (!received.contains(a + "=A") || !received.contains(b + "=B")) {
                throw new IOException("父连接收到的流 ID 或内容不符");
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
