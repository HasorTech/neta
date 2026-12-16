/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.listen;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 接入 A、B 后等待空闲。关闭 A 仍有 B，关闭 B 后监听器才空闲。
 *
 * <pre>{@code
 * A + B -> waitIdle -> close A -> close B -> count=0
 * }</pre>
 */
public class WaitIdleExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, TcpProvider.newConfig());
            var accepted = new ArrayBlockingQueue<SoChannel<?>>(2);
            listener.onAccept(accepted::offer);

            try (Socket peerA = new Socket(); Socket peerB = new Socket()) {
                SoChannel<?> a = connect(peerA, listener, accepted);
                SoChannel<?> b = connect(peerB, listener, accepted);
                System.out.println("接入后连接数 = " + listener.getChannelCount());

                var worker = Executors.newSingleThreadExecutor();
                try {
                    var idle = worker.submit(() -> {
                        listener.waitIdle();
                        return listener.getChannelCount();
                    });
                    a.close().get(5, TimeUnit.SECONDS);
                    System.out.println("关闭 A，连接数 = " + listener.getChannelCount() + "，等待已完成 = " + idle.isDone());

                    b.close().get(5, TimeUnit.SECONDS);
                    long count = idle.get(5, TimeUnit.SECONDS);
                    System.out.println("waitIdle 返回，连接数 = " + count);
                    if (count != 0) {
                        throw new IOException("仍有存活连接");
                    }
                } finally {
                    worker.shutdownNow();
                }
            }
        }
    }

    private static SoChannel<?> connect(Socket peer, NetListen listener, ArrayBlockingQueue<SoChannel<?>> accepted) throws Exception {
        peer.connect(listener.getLocalAddr(), 5000);
        SoChannel<?> channel = accepted.poll(5, TimeUnit.SECONDS);
        if (channel == null) {
            throw new IOException("等待接入超时");
        }
        return channel;
    }
}
