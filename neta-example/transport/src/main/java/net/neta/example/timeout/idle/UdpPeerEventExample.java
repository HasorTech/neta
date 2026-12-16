/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.idle;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 只收一个包，随后在本地发布进度事件。观察事件如何重置空闲时间，期间没有网络收发。
 *
 * <pre>{@code
 * UDP -> 600 ms -> fireEvent() -> idle 1 s -> close
 * }</pre>
 */
public class UdpPeerEventExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(); //
             DatagramSocket client = new DatagramSocket(local)) {

            NetListen listen = startServer(server);
            client.send(new DatagramPacket(new byte[] { 'A' }, 1, listen.getLocalAddr()));

            listen.waitAnyAccept();
            listen.waitIdle();
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setIdleTimeoutMs(1000);

        server.subscribeEvent(payload -> {
            return payload.getEvent().getEventType() == String.class;
        }, payload -> {
            System.out.println("收到本地事件 " + payload.getEvent().getData());
        });

        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            pip.addLast("text", new StringDuplex());

            var peer = (UdpChannel) pip.getChannel();
            long start = System.nanoTime();
            System.out.println("创建通道 " + peer.getChannelId() + "，空闲超时 " + config.getIdleTimeoutMs() + " ms");
            peer.onClose(c -> {
                System.out.printf("通道回收，存活 %d ms%n", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            });

            pip.schedule(() -> {
                System.out.printf("%d ms 调用 fireEvent()%n", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                peer.fireEvent(String.class, "progress");
            }, 600, TimeUnit.MILLISECONDS);
        }, config);
    }
}