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
 * 客户端开的双向流初始接收额度为 0。客户端先发送请求，再单独放开这条流的回复额度。
 *
 * <pre>{@code
 * client -> Q -> server
 * client <- R <- wait for MAX_STREAM_DATA(1)
 * }</pre>
 */
public class StreamFlowControlExample {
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
            var replies = new LinkedBlockingQueue<String>();
            client.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        ByteBuf data = message.content();
                        replies.offer(data.readString(data.readableBytes(), StandardCharsets.US_ASCII));
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false).setTpInitialMaxStreamDataBidiLocal(0));

            QuicStreamChannel stream = connection.newBidiStreamSync();
            stream.sendRawData(new byte[] { 'Q' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel peer = incoming.poll(5, TimeUnit.SECONDS);
            if (peer == null) {
                throw new IOException("服务端未收到请求");
            }

            var reply = peer.sendRawData(new byte[] { 'R' });
            peer.getParent().ping(5000).get(6, TimeUnit.SECONDS);
            System.out.println("流额度为 0，回复完成 = " + reply.isDone());
            if (reply.isDone()) {
                throw new IOException("流额度为零时写入已结束");
            }

            stream.sendMaxDataSize(1).get(5, TimeUnit.SECONDS);
            reply.get(5, TimeUnit.SECONDS);
            String result = replies.poll(5, TimeUnit.SECONDS);
            System.out.println("增加流额度后收到 " + result);
            if (!StringUtils.equals("R", result)) {
                throw new IOException("没有收到回复");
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
