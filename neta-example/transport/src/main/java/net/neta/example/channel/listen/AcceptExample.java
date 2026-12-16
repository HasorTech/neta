/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.listen;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 依次接入两条连接，再由服务端逐条关闭。监听器统计存活连接，每条连接通过 onClose 报告退出。
 *
 * <pre>{@code
 * accept A -> accept B -> close B -> close A
 *     1           2          1          0
 * }</pre>
 */
public class AcceptExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, TcpProvider.newConfig());
            var accepted = new LinkedBlockingQueue<SoChannel<?>>();
            listener.onAccept(channel -> {
                System.out.printf("接入 channel %d，当前连接数=%d%n", channel.getChannelId(), listener.getChannelCount());
                channel.onClose(closed -> {
                    System.out.printf("关闭 channel %d，当前连接数=%d%n", closed.getChannelId(), listener.getChannelCount());
                });
                accepted.offer(channel);
            });

            try (Socket a = connect(listener)) {
                SoChannel<?> first = awaitAccept(accepted);
                try (Socket b = connect(listener)) {
                    SoChannel<?> second = awaitAccept(accepted);
                    // 主动关闭整条连接。仅对端结束发送时，本端仍可写。
                    second.close().get(5, TimeUnit.SECONDS);
                }
                first.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static SoChannel<?> awaitAccept(LinkedBlockingQueue<SoChannel<?>> accepted) throws Exception {
        SoChannel<?> channel = accepted.poll(5, TimeUnit.SECONDS);
        if (channel == null) {
            throw new IOException("等待接入超时");
        }
        return channel;
    }

    private static Socket connect(NetListen listener) throws IOException {
        Socket peer = new Socket("127.0.0.1", listener.getListenPort());
        peer.setSoTimeout(5000);
        return peer;
    }
}
