/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.idle;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 客户端只发一个包就退出。服务端收不到 UDP 关闭通知，空闲期满后自行回收逻辑通道。
 *
 * <pre>{@code
 * client -> A -> peer -> idle 1 s -> close peer
 * }</pre>
 */
public class UdpPeerIdleExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager()) {
            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(1500);
            config.setIdleTimeoutMs(1000);
            var listen = server.bind(local, pip -> {
                pip.addLast("text", new StringDuplex());
            }, config);

            try (DatagramSocket client = new DatagramSocket(local)) {
                client.send(new DatagramPacket(new byte[] { 'A' }, 1, listen.getLocalAddr()));
                listen.waitAnyAccept();
            }

            System.out.println("客户端已退出，服务端通道数 " + listen.getChannelCount());
            listen.waitIdle();
            System.out.println("空闲回收后，服务端通道数 " + listen.getChannelCount());
        }
    }
}