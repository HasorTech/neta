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
 * 两次发送产生两个数据报。第二个数据报包含换行，接收管线只做文本转换，保留换行。
 *
 * <pre>{@code
 * A    -> datagram -> A    (1 byte)
 * B\nC -> datagram -> B\nC (3 bytes)
 * }</pre>
 */
public class DatagramBoundaryExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); DatagramSocket peer = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            NetListen listener = startServer(server);
            for (String text : List.of("A", "B\nC")) {
                String reply = exchange(peer, listener.getLocalAddr(), text);
                if (!StringUtils.equals(text, reply)) {
                    throw new IOException("unexpected datagram " + reply);
                }
            }
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        UdpSoConfig config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);

        server.subscribe(PlayLoad::isInbound, payload -> {
            NetChannel channel = (NetChannel) payload.getSource();
            String text = (String) payload.getData();
            System.out.printf("[数据报] %s  字节数=%d%n", text.replace("\n", "\\n"), text.getBytes(StandardCharsets.UTF_8).length);
            channel.sendData(text);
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
