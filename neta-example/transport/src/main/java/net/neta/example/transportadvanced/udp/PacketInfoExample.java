/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udp;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 通配地址监听时，回包沿用请求的目的 IP。需加载 UDP 原生库，并能访问两个回环地址。
 *
 * <pre>{@code
 * C -> 127.0.0.1 -> channel X -> reply from 127.0.0.1
 * C -> 127.0.0.2 -> channel Y -> reply from 127.0.0.2
 * }</pre>
 */
public class PacketInfoExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); DatagramSocket peer = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            NetListen listener = startServer(server);
            peer.setSoTimeout(5000);
            for (String ip : List.of("127.0.0.1", "127.0.0.2")) {
                var target = new InetSocketAddress(ip, listener.getListenPort());
                peer.send(new DatagramPacket(new byte[] { 1 }, 1, target));

                DatagramPacket reply = new DatagramPacket(new byte[64], 64);
                peer.receive(reply);
                String local = new String(reply.getData(), 0, reply.getLength(), StandardCharsets.UTF_8);
                System.out.printf("请求目的=%s  服务端本地=%s  回包来源=%s%n", target, local, reply.getSocketAddress());
                if (!target.equals(reply.getSocketAddress()) || !StringUtils.equals(ip, local)) {
                    throw new IOException("回包地址与请求目的地址不一致");
                }
            }
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        UdpSoConfig config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setPacketInfoEnabled(true);

        server.subscribe(PlayLoad::isInbound, payload -> {
            NetChannel channel = (NetChannel) payload.getSource();
            var local = (InetSocketAddress) channel.getLocalAddr();
            System.out.println("channel " + channel.getChannelId() + " 收到发往 " + local + " 的报文");
            channel.sendData(local.getAddress().getHostAddress());
        });
        return server.bind(new InetSocketAddress("0.0.0.0", 0), initializer(), config);
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
        };
    }
}
