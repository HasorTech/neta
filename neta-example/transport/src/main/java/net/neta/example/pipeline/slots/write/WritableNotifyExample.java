/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.write;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 连续发送 100 行，对端每隔 20 ms 读取一行。发送端不可写时等待 whenWritable() 通知，醒来后重新检查再发送。
 *
 * <pre>{@code
 * isWritable() = false -> whenWritable().get() -> recheck
 * isWritable() = true  -> sendData()           -> next message
 * }</pre>
 */
public class WritableNotifyExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.setReceiveBufferSize(16 * 1024);
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var config = TcpProvider.newConfig();
            config.setSoSndBuf(4096);
            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), config);
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                var receiver = new FutureTask<>(() -> receiveSlowly(peer));
                new Thread(receiver, "slow-receiver").start();

                System.out.println("[发送端] 开始连续发送 100 条消息");
                var outstanding = new ArrayDeque<Future<?>>();
                for (int i = 1; i <= 100; i++) {
                    // 请求出队后可能仍在写入，应用最多保留 32 个未完成的发送结果。
                    if (outstanding.size() == 32) {
                        outstanding.removeFirst().get(5, TimeUnit.SECONDS);
                    }
                    // 仅暂停生产者，管线继续发送已入队的消息。通知不预留容量，醒来后重新检查。
                    if (!channel.isWritable()) {
                        System.out.printf("[发送端] 暂停发送第 %d 条，等待可写通知%n", i);
                        long start = System.nanoTime();
                        do {
                            channel.whenWritable().get(5, TimeUnit.SECONDS);
                        } while (!channel.isWritable());
                        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                        System.out.printf("[发送端] 收到通知，等待了 %d ms，恢复发送第 %d 条%n", elapsed, i);
                    }
                    outstanding.addLast(channel.sendData(message(i) + "\n"));
                }

                for (var send : outstanding) {
                    send.get(5, TimeUnit.SECONDS);
                }
                receiver.get(5, TimeUnit.SECONDS);
            }
        }
    }

    public static ProtoInitializer initializer() {
        ProtoConfig slots = new ProtoConfig();
        slots.setSndSlotSize(4);
        return pip -> pip.nextEncoder("text", slots, new StringEncoder(StandardCharsets.UTF_8));
    }

    private static String message(int index) {
        return index + ":" + "A".repeat(8192);
    }

    private static Void receiveSlowly(Socket peer) throws Exception {
        var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
        for (int i = 1; i <= 100; i++) {
            Thread.sleep(20);
            if (!StringUtils.equals(message(i), reader.readLine())) {
                throw new IOException("第 " + i + " 条消息不匹配");
            }
            if (i % 10 == 0) {
                System.out.printf("[接收端] 已按序消费 %d 条消息%n", i);
            }
        }
        return null;
    }
}
