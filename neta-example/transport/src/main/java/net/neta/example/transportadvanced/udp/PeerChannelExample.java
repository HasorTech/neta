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
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一个监听端口按来源区分对端。A 再次发送时沿用第一次的通道。
 *
 * <pre>{@code
 * A1 -> port A -> channel X
 * B1 -> port B -> channel Y
 * A2 -> port A -> channel X
 * }</pre>
 */
public class PeerChannelExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(); DatagramSocket a = new DatagramSocket(local); DatagramSocket b = new DatagramSocket(local)) {
            SocketAddress address = startServer(server).getLocalAddr();
            String first = exchange(a, address, "A1");
            String second = exchange(b, address, "B1");
            String third = exchange(a, address, "A2");
            if (!StringUtils.equals(first, third) || StringUtils.equals(first, second)) {
                throw new IOException("unexpected channel IDs " + List.of(first, second, third));
            }
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        UdpSoConfig config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);

        server.subscribe(PlayLoad::isInbound, payload -> {
            NetChannel channel = (NetChannel) payload.getSource();
            long id = channel.getChannelId();
            System.out.printf("%s -> %s -> channel %d%n", payload.getData(), channel.getRemoteAddr(), id);
            channel.sendData(Long.toString(id));
        });

        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config);
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
        };
    }

    private static String exchange(DatagramSocket peer, SocketAddress address, String text) throws IOException {
        peer.setSoTimeout(5000);
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        peer.send(new DatagramPacket(bytes, bytes.length, address));

        DatagramPacket reply = new DatagramPacket(new byte[1500], 1500);
        peer.receive(reply);
        return new String(reply.getData(), 0, reply.getLength(), StandardCharsets.UTF_8);
    }
}
