/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.idle;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 已发送数据的双向流空闲超时后关闭。父连接仍能完成 PING 并创建新流。
 *
 * 主动触发空闲超时会打印 QuicIdleTimeoutException，随后应看到新流 ID。
 *
 * <pre>{@code
 * stream A -> idle -> close
 * parent   -> PING -> stream B
 * }</pre>
 */
public class QuicStreamIdleExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); //
             NetManager client = new NetManager()) {

            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false).setStreamIdleTimeoutMs(500));

            QuicStreamChannel a = connection.newBidiStreamSync();
            var closed = new ArrayBlockingQueue<Long>(1);
            var timeouts = new ArrayBlockingQueue<Throwable>(1);
            a.subscribe(message -> {
                return message.getError() instanceof QuicIdleTimeoutException;
            }, SubscribeMode.SYNC, message -> {
                timeouts.offer(message.getError());
            });
            a.onClose(channel -> {
                closed.offer(a.getStreamId());
            });

            a.sendRawData(new byte[] { 'A' }).get(5, TimeUnit.SECONDS);
            Long id = closed.poll(5, TimeUnit.SECONDS);
            Throwable timeout = timeouts.poll(5, TimeUnit.SECONDS);
            System.out.println("流空闲超时 " + timeout);
            if (timeout == null || id == null || id != a.getStreamId() || connection.isClose()) {
                throw new IOException("子流未独立关闭");
            }

            connection.ping(5000).get(6, TimeUnit.SECONDS);
            QuicStreamChannel b = connection.newBidiStreamSync();
            System.out.printf("流 %d 已关闭，原连接新建流 %d%n", id, b.getStreamId());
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