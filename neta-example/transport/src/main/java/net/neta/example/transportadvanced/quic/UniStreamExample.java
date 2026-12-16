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
 * 单向流只能沿创建方向发送。服务端另开一条单向流回复，两次接收的流 ID 不同。
 *
 * <pre>{@code
 * client -> stream A -> server
 * client <- stream B <- server
 * }</pre>
 */
public class UniStreamExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var incoming = subscribe(server);
            var replies = subscribe(client);
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false));

            QuicStreamChannel stream = connection.newUniStreamSync();
            stream.sendRawData(new byte[] { 'Q' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel request = incoming.poll(5, TimeUnit.SECONDS);
            if (request == null || !request.isUni()) {
                throw new IOException("没有收到单向流请求");
            }

            // 单向流不能反向写入，服务端另开一条流。
            QuicStreamChannel reply = request.getParent().newUniStreamSync();
            reply.sendRawData(new byte[] { 'R' }).get(5, TimeUnit.SECONDS);
            QuicStreamChannel response = replies.poll(5, TimeUnit.SECONDS);
            if (response == null || !response.isUni() || response.getStreamId() == stream.getStreamId()) {
                throw new IOException("应答流方向或 ID 不符");
            }
        }
    }

    private static LinkedBlockingQueue<QuicStreamChannel> subscribe(NetManager neta) {
        var inbox = new LinkedBlockingQueue<QuicStreamChannel>();
        neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
            if (payload.getData() instanceof QuicMessage message) {
                try {
                    ByteBuf data = message.content();
                    String text = data.readString(data.readableBytes(), StandardCharsets.US_ASCII);
                    System.out.printf("收到 stream=%d data=%s%n", message.streamId(), text);
                    inbox.offer((QuicStreamChannel) payload.getSource());
                } finally {
                    message.release();
                }
            }
        });
        return inbox;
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
