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
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 关闭 A 对应的逻辑通道，监听端口仍然接收 B。A 从原端口再次发送会建立新通道。
 *
 * <pre>{@code
 * A -> X -> close X -> A -> Z
 * B -> Y -----------> B -> Y
 * }</pre>
 */
public class PeerCloseExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(); DatagramSocket a = new DatagramSocket(local); DatagramSocket b = new DatagramSocket(local)) {
            SocketAddress address = startServer(server).getLocalAddr();
            String first = exchange(a, address, "A1");
            String other = exchange(b, address, "B1");

            System.out.println("关闭 A 的逻辑通道 " + first);
            server.findChannel(Long.parseLong(first)).close().get(5, TimeUnit.SECONDS);

            String same = exchange(b, address, "B2");
            String replacement = exchange(a, address, "A2");
            if (!StringUtils.equals(other, same) || StringUtils.equals(first, replacement)) {
                throw new IOException("UDP 逻辑通道生命周期不符");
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

        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8)), config);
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
