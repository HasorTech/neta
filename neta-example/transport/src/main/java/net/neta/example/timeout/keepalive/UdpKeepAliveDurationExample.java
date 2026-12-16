/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.keepalive;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 两个对端各发一个包。服务端只给 B 续期，观察两个逻辑通道的实际回收时间。
 *
 * <pre>{@code
 * A -> idle 1s -> close
 * B -> keepAlive(3s) -------> close
 * }</pre>
 */
public class UdpKeepAliveDurationExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(); //
             DatagramSocket a = new DatagramSocket(local); //
             DatagramSocket b = new DatagramSocket(local)) {

            NetListen listen = startServer(server);
            a.send(new DatagramPacket(new byte[] { 'A' }, 1, listen.getLocalAddr()));
            b.send(new DatagramPacket(new byte[] { 'B' }, 1, listen.getLocalAddr()));

            // 两个对端都不再发包，等待服务端分别回收它们。
            listen.waitAnyAccept();
            listen.waitIdle();
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setIdleTimeoutMs(1000);

        server.subscribe(PlayLoad::isInbound, payload -> {
            var peer = (UdpChannel) payload.getSource();
            String name = (String) payload.getData();
            long start = System.nanoTime();
            peer.onClose(c -> {
                System.out.printf("%s 回收，距收包 %d ms%n", name, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            });

            if (StringUtils.equals("B", name)) {
                // 只延长本地通道的有效期，不向对端发送心跳包。
                peer.keepAlive(3, TimeUnit.SECONDS);
            }
            System.out.printf("收到 %s，通道 %d%n", name, peer.getChannelId());
        });

        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            pip.addLast("text", new StringDuplex());
        }, config);
    }
}
