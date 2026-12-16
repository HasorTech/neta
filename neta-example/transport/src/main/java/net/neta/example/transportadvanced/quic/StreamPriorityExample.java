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
import java.util.List;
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
 * 两条流先在零额度下排队，再一起获得发送机会。优先级影响本地调度，不保证跨流到达顺序。
 *
 * <pre>{@code
 * low(7)  -> wait --+
 * high(0) -> wait --+-- MAX_DATA -> peer
 * }</pre>
 */
public class StreamPriorityExample {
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

            QuicStreamChannel low = connection.newBidiStreamSync();
            QuicStreamChannel high = connection.newBidiStreamSync();
            low.setPriority(7);
            high.setPriority(0);
            var background = low.sendRawData(new byte[] { 'L' });
            var urgent = high.sendRawData(new byte[] { 'H' });
            connection.ping(5000).get(6, TimeUnit.SECONDS);

            if (background.isDone() || urgent.isDone()) {
                throw new IOException("两条流未同时等待连接额度");
            }

            // 先只给一个字节，观察哪条流先使用额度，再让另一条继续。
            peer.sendMaxDataSize(1).get(5, TimeUnit.SECONDS);
            String first = inbox.poll(5, TimeUnit.SECONDS);
            System.out.println("先提交 L，后提交 H，最先收到 " + first);
            peer.sendMaxDataSize(2).get(5, TimeUnit.SECONDS);
            background.get(5, TimeUnit.SECONDS);
            urgent.get(5, TimeUnit.SECONDS);
            String second = inbox.poll(5, TimeUnit.SECONDS);
            System.out.println("随后收到 " + second);
            if (!List.of("LH", "HL").contains(first + second)) {
                throw new IOException("两条流未完整交付");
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
