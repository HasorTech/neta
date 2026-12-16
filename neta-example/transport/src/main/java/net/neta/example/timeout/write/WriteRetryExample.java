/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.write;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udp.UdpProvider;

/**
 * 应用只发送一次。若底层报告写超时，Neta 等待 300 ms 后再尝试一次。
 * 回环通常首次写入就成功。对端没有回复也不会触发写重试。
 *
 * <pre>{@code
 * sendData(A) -> write -> success -> peer
 *                      -> timeout -> wait 300 ms -> retry
 * }</pre>
 */
public class WriteRetryExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (DatagramSocket peer = new DatagramSocket(local);//
             NetManager client = new NetManager()) {

            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(1500);
            config.setSndWriteRetryCount(1);
            config.setSndWriteRetryIntervalMs(300);

            var channel = client.connectSync(peer.getLocalSocketAddress(), pip -> {
            }, config);
            channel.sendData(new byte[] { 'A' }).get(5, TimeUnit.SECONDS);

            peer.setSoTimeout(3000);
            var packet = new DatagramPacket(new byte[1], 1);
            peer.receive(packet);
            System.out.println("对端收到 " + (char) packet.getData()[0]);
        }
    }
}