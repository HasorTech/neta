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
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udp.UdpChannel;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 服务端处理耗时任务时调用一次 keepAlive()，从调用时重新计算 1 秒空闲时间。
 *
 * <pre>{@code
 * UDP -> 600 ms -> keepAlive() -> idle 1 s -> close
 * }</pre>
 */
public class UdpKeepAliveExample {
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

        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            pip.addLast("text", new StringDuplex());

            var peer = (UdpChannel) pip.getChannel();
            long start = System.nanoTime();
            System.out.println("创建通道 " + peer.getChannelId() + "，空闲超时 " + config.getIdleTimeoutMs() + " ms");
            peer.onClose(c -> {
                System.out.printf("通道回收，存活 %d ms%n", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
            });

            pip.schedule(() -> {
                System.out.printf("%d ms 调用 keepAlive()%n", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                peer.keepAlive();
            }, 600, TimeUnit.MILLISECONDS);
        }, config);
    }
}