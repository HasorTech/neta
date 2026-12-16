/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.idle;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一端口每隔 600 ms 发一次包。收发会自动续期，停发并等通道回收后再发一次，对比通道 ID。
 *
 * <pre>{@code
 * A1 -> 600 ms -> A2 -> 600 ms -> A3 -> idle 1 s -> A4
 * X               X               X     close X     Y
 * }</pre>
 */
public class UdpPeerActivityExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager();//
             DatagramSocket client = new DatagramSocket(local)) {

            NetListen listen = startServer(server);
            client.setSoTimeout(3000);

            exchange(client, listen, "A1");
            Thread.sleep(600);
            exchange(client, listen, "A2");
            Thread.sleep(600);
            exchange(client, listen, "A3");

            listen.waitIdle();
            System.out.println("原通道已回收，从同一端口再次发包");
            exchange(client, listen, "A4");
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setIdleTimeoutMs(1000);

        server.subscribe(PlayLoad::isInbound, payload -> {
            var peer = (UdpChannel) payload.getSource();
            peer.sendData("通道 " + peer.getChannelId());
        });

        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
        }, config);
    }

    private static void exchange(DatagramSocket client, NetListen listen, String text) throws IOException {
        byte[] data = text.getBytes(StandardCharsets.UTF_8);
        client.send(new DatagramPacket(data, data.length, listen.getLocalAddr()));

        var reply = new DatagramPacket(new byte[1500], 1500);
        client.receive(reply);
        System.out.println(text + " -> " + new String(reply.getData(), 0, reply.getLength(), StandardCharsets.UTF_8));
    }
}