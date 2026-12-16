/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.manage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 对照监听器、主动连接和接入连接的身份。两端的本地地址与远端地址互为对应。
 *
 * <pre>{@code
 * client (local A, remote B) -> listener B
 * server (local B, remote A) <- accept
 * }</pre>
 */
public class ChannelInfoExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, TcpProvider.newConfig());
            var accepted = new ArrayBlockingQueue<SoChannel<?>>(1);
            listener.onAccept(accepted::offer);

            NetChannel client = neta.connectSync(listener.getLocalAddr(), pip -> {
            }, TcpProvider.newConfig());
            SoChannel<?> server = accepted.poll(5, TimeUnit.SECONDS);
            if (server == null) {
                throw new IOException("等待接入超时");
            }

            System.out.println("监听器 id=" + listener.getChannelId() + " local=" + listener.getLocalAddr());
            printInfo(client);
            printInfo(server);
            if (!client.getLocalAddr().equals(server.getRemoteAddr()) || !client.getRemoteAddr().equals(server.getLocalAddr())) {
                throw new IOException("连接两端地址不匹配");
            }
        }
    }

    private static void printInfo(SoChannel<?> channel) {
        System.out.printf("id=%d listen=%s client=%s server=%s created=%d local=%s remote=%s%n", channel.getChannelId(), channel.isListen(), channel.isClient(), channel.isServer(), channel.getCreatedTime(), channel.getLocalAddr(), channel.getRemoteAddr());
    }
}
