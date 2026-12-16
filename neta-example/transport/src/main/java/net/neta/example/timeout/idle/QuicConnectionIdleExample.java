/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.idle;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicIdleTimeoutException;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 两端分别声明 1 秒、3 秒空闲上限。观察协商后整个连接的关闭时间。
 *
 * <pre>{@code
 * client (1 s) <-> server (3 s) -> idle -> close connection
 * }</pre>
 */
public class QuicConnectionIdleExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var local = new InetSocketAddress("127.0.0.1", 0);
            var listen = server.bind(local, pip -> {
            }, config(true).setTpMaxIdleTimeout(3000));
            var connection = client.connectSync(listen.getLocalAddr(), pip -> {
            }, config(false).setTpMaxIdleTimeout(1000));

            // 两端都非零时取较小值，实际超时还受三倍探测超时（PTO）下限约束。
            var closed = new ArrayBlockingQueue<Long>(1);
            long start = System.nanoTime();
            connection.subscribe(message -> {
                return message.getError() instanceof QuicIdleTimeoutException;
            }, SubscribeMode.SYNC, message -> {
                System.out.println("连接空闲超时 " + message.getError());
            });

            connection.onClose(c -> {
                closed.offer(System.nanoTime() - start);
            });

            Long elapsed = closed.poll(10, TimeUnit.SECONDS);
            if (elapsed == null) {
                throw new IllegalStateException("未观察到 QUIC 连接关闭");
            }
            System.out.printf("连接已关闭，握手后经过 %d ms%n", TimeUnit.NANOSECONDS.toMillis(elapsed));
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