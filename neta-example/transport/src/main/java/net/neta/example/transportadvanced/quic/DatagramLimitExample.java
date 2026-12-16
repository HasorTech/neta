/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 协商上限包含 DATAGRAM 帧头。先发一个小报文，再尝试发送与整帧上限一样大的载荷。
 *
 * <pre>{@code
 * frame limit 64 -> payload 1  -> accepted
 *                -> payload 64 -> rejected
 * }</pre>
 */
public class DatagramLimitExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var received = new LinkedBlockingQueue<Integer>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof QuicDatagramMessage message) {
                    try {
                        received.offer(message.content().readableBytes());
                    } finally {
                        message.release();
                    }
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true).setTpInitialDatagramFrameMaxData(64));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false).setTpInitialDatagramFrameMaxData(64));

            int limit = Math.toIntExact(connection.getDatagramFrameSize());
            var datagrams = connection.openDatagramChannel().get(5, TimeUnit.SECONDS);
            datagrams.sendData(QuicDatagramMessage.of(ByteBuf.wrap(new byte[1]))).get(5, TimeUnit.SECONDS);
            if (!Integer.valueOf(1).equals(received.poll(5, TimeUnit.SECONDS))) {
                throw new IOException("未收到小报文");
            }
            System.out.println("整帧上限 " + limit + "，已收到 1 字节载荷");

            try {
                datagrams.sendData(QuicDatagramMessage.of(ByteBuf.wrap(new byte[limit]))).get(5, TimeUnit.SECONDS);
                throw new IOException("超限报文未被拒绝");
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof IOException) || !error.getCause().getMessage().contains("max_datagram_frame_size")) {
                    throw error;
                }
                System.out.println("加上帧头后超限 " + error.getCause());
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
