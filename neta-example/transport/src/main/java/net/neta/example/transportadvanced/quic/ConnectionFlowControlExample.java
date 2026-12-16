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
 * 服务端把连接接收额度设为 0。两条流都要等待同一个 MAX_DATA 更新，才能发出各自的字节。
 *
 * <pre>{@code
 * A + B -> credit 0 -> wait
 * MAX_DATA(2)       -> A + B
 * }</pre>
 */
public class ConnectionFlowControlExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        ByteBuf data = message.content();
                        inbox.offer(data.readString(data.readableBytes(), StandardCharsets.US_ASCII));
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true).setTpInitialFrameMaxData(0));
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
            QuicStreamChannel b = connection.newBidiStreamSync();
            var first = a.sendRawData(new byte[] { 'A' });
            var second = b.sendRawData(new byte[] { 'B' });
            connection.ping(5000).get(6, TimeUnit.SECONDS);
            System.out.printf("接收额度=%d，A 完成=%s，B 完成=%s%n", peer.getMaxDataSize(), first.isDone(), second.isDone());
            if (first.isDone() || second.isDone()) {
                throw new IOException("连接额度为零时写入已结束");
            }

            peer.sendMaxDataSize(2).get(5, TimeUnit.SECONDS);
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            var received = Arrays.asList(inbox.poll(5, TimeUnit.SECONDS), inbox.poll(5, TimeUnit.SECONDS));
            System.out.println("增加连接额度后收到 " + received);
            if (!received.contains("A") || !received.contains("B")) {
                throw new IOException("未收到两条流的数据");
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
