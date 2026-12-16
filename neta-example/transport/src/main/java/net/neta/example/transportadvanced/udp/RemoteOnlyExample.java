/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udp;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 客户端向 A 发送。B 用另一个端口发给同一客户端。关闭来源限制后能收到 B，后续发送仍然给 A。
 *
 * <pre>{@code
 * remoteOnly=true    B -> filtered      A -> client -> A
 * remoteOnly=false   B -> client        A -> client -> A
 * }</pre>
 */
public class RemoteOnlyExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager neta = new NetManager(); DatagramSocket a = new DatagramSocket(local); DatagramSocket b = new DatagramSocket(local)) {
            a.setSoTimeout(5000);
            receive(neta, a, b, true);
            receive(neta, a, b, false);
        }
    }

    private static void receive(NetManager neta, DatagramSocket a, DatagramSocket b, boolean remoteOnly) throws Exception {
        UdpSoConfig config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setRcvRemoteOnly(remoteOnly);

        NetChannel client = neta.connectSync(a.getLocalSocketAddress(), initializer(), config);
        var inbox = new LinkedBlockingQueue<String>();
        client.subscribe(PlayLoad::isInbound, payload -> {
            inbox.offer((String) payload.getData());
        });

        // 从 A 实际收到的包取得客户端地址。允许其他来源时，本地绑定地址可能是通配地址。
        client.sendData("hello").get(5, TimeUnit.SECONDS);
        var packet = new DatagramPacket(new byte[64], 64);
        a.receive(packet);
        SocketAddress target = packet.getSocketAddress();

        b.send(new DatagramPacket(new byte[] { 'B' }, 1, target));
        String fromB = remoteOnly ? inbox.poll(300, TimeUnit.MILLISECONDS) : inbox.poll(5, TimeUnit.SECONDS);
        a.send(new DatagramPacket(new byte[] { 'A' }, 1, target));
        String fromA = inbox.poll(5, TimeUnit.SECONDS);
        System.out.printf("remoteOnly=%s  B 发来=%s  A 发来=%s%n", remoteOnly, fromB == null ? "未收到" : fromB, fromA);
        if (!StringUtils.equals(fromB, remoteOnly ? null : "B") || !StringUtils.equals(fromA, "A")) {
            throw new IOException("接收来源与配置不一致");
        }

        client.sendData("again").get(5, TimeUnit.SECONDS);
        a.receive(packet);
        String reply = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
        System.out.println("默认发送目标 " + client.getRemoteAddr() + "，[A] 收到 " + reply);
        if (!StringUtils.equals("again", reply) || !client.getRemoteAddr().equals(a.getLocalSocketAddress())) {
            throw new IOException("默认发送目标发生变化");
        }
        client.close().get(5, TimeUnit.SECONDS);
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
        };
    }
}
