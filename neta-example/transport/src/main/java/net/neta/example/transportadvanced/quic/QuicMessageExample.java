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
 * 在子流上发送两段数据。由子流提供 ID，第二段携带 FIN。逐段等待对端确认观察到的数据。
 *
 * <pre>{@code
 * stream -> A (fin=false) -> peer
 * stream -> B (fin=true)  -> peer
 * }</pre>
 */
public class QuicMessageExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof QuicMessage message) {
                    try {
                        ByteBuf bytes = message.content();
                        String text = bytes.readString(bytes.readableBytes(), StandardCharsets.US_ASCII);
                        inbox.offer(message.streamId() + " " + text + " fin=" + message.isFin());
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
            for (String text : List.of("A", "B")) {
                boolean fin = StringUtils.equals(text, "B");
                ByteBuf data = ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
                stream.sendData(QuicMessage.of(data, fin)).get(5, TimeUnit.SECONDS);

                String actual = inbox.poll(5, TimeUnit.SECONDS);
                System.out.println("[接收] " + actual);
                if (!StringUtils.equals(stream.getStreamId() + " " + text + " fin=" + fin, actual)) {
                    throw new IOException("流消息不符");
                }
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
