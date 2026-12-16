/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.connect;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.security.KeyStore;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 同步开流的等待上限包含本地初始化耗时。故意让第一次初始化过慢，随后改用正常初始化。
 *
 * <pre>{@code
 * slow initializer -> timeout
 * normal initializer -> open
 * }</pre>
 */
public class QuicStreamConnectTimeoutExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));

            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false).setStreamConnectionTimeoutMs(300));

            // 仅为演示超时。实际初始化方法应迅速返回，避免阻塞工作线程。
            connection.setStreamInitializer(pip -> {
                try {
                    Thread.sleep(600);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                connection.newBidiStreamSync();
                throw new IOException("开流未超时");
            } catch (SocketTimeoutException timeout) {
                System.out.println(timeout.getMessage());
            }

            // 恢复连接时指定的初始化器。
            connection.setStreamInitializer(null);
            QuicStreamChannel stream = connection.newBidiStreamSync();
            System.out.println("原连接新建流 " + stream.getStreamId());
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
