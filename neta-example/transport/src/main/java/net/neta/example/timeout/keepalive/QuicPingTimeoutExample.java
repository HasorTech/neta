/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.keepalive;
import java.io.InputStream;
import java.net.*;
import java.security.KeyStore;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 握手后让回环中继停止转发，PING 收不到 ACK，观察本次探测失败。
 *
 * <pre>{@code
 * handshake: client <-> relay <-> server
 * PING:      client --> relay  X  server
 * }</pre>
 */
public class QuicPingTimeoutExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(); //
             NetManager client = new NetManager(); //
             DatagramSocket relay = new DatagramSocket(local)) {

            var listen = server.bind(local, pip -> {
            }, config(true));
            QuicChannel connection = connectThroughRelay(client, relay, listen.getLocalAddr());

            // 此时中继仍占用端口，但不再转发。500 ms 是 PING 本身的期限。
            try {
                connection.ping(500).get(5, TimeUnit.SECONDS);
                throw new IllegalStateException("中继已停止，不应收到 ACK");
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof TimeoutException)) {
                    throw error;
                }

                System.out.println("探测超时 " + error.getCause());
                System.out.println("连接已关闭 " + connection.isClose());
            }
        }
    }

    // 仅握手阶段在同一线程转发双向 UDP 数据报，连接建立后立即停止。
    private static QuicChannel connectThroughRelay(NetManager client, DatagramSocket relay, SocketAddress server) throws Exception {
        var connecting = client.connectAsync(relay.getLocalSocketAddress(), pip -> {
        }, config(false));
        SocketAddress sender = null;
        relay.setSoTimeout(100);
        byte[] data = new byte[65535];
        while (!connecting.isDone()) {
            var packet = new DatagramPacket(data, data.length);
            try {
                relay.receive(packet);
            } catch (SocketTimeoutException idle) {
                continue;
            }

            if (server.equals(packet.getSocketAddress())) {
                packet.setSocketAddress(sender);
            } else {
                sender = packet.getSocketAddress();
                packet.setSocketAddress(server);
            }
            relay.send(packet);
        }
        return (QuicChannel) connecting.get();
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
