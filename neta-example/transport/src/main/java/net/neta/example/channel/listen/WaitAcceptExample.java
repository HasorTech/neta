/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.listen;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * A 已接入时 waitAnyAccept 立即返回。waitAnyNewAccept 还要等 B 接入。
 *
 * <pre>{@code
 * A -> waitAnyAccept     -> count=1
 *      waitAnyNewAccept  -> B -> count=2
 * }</pre>
 */
public class WaitAcceptExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, TcpProvider.newConfig());
            try (Socket a = new Socket(); Socket b = new Socket()) {
                a.connect(listener.getLocalAddr(), 5000);
                listener.waitAnyAccept();
                System.out.println("A 已接入，连接数 = " + listener.getChannelCount());

                // 已有 A，第二次调用无需等到 B 接入。
                listener.waitAnyAccept();
                System.out.println("waitAnyAccept 返回，连接数 = " + listener.getChannelCount());

                var worker = Executors.newSingleThreadExecutor();
                try {
                    var next = worker.submit(() -> {
                        listener.waitAnyNewAccept();
                        return listener.getChannelCount();
                    });
                    Thread.sleep(200);
                    System.out.println("B 接入前，等待新连接已完成 = " + next.isDone());
                    b.connect(listener.getLocalAddr(), 5000);
                    long count = next.get(5, TimeUnit.SECONDS);
                    System.out.println("waitAnyNewAccept 返回，连接数 = " + count);
                    if (count != 2) {
                        throw new IOException("未等到 B 接入");
                    }
                } finally {
                    worker.shutdownNow();
                }
            }
        }
    }
}
