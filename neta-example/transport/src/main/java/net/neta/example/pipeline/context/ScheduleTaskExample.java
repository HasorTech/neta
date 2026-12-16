/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.context;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 首条消息启动一次 200 ms 定时任务。即使后面没有新消息，batch 也会在到期后刷新。
 *
 * <pre>{@code
 * sendData(A,B) -> batch [AB] -> schedule(200 ms)
 *                                      |
 * peer [AB]     <- text       <- flush("batch")
 * }</pre>
 */
public class ScheduleTaskExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                long start = System.nanoTime();
                channel.sendData(new String[] { "A", "B" }).get(5, TimeUnit.SECONDS);

                // 发送端不再写入，也不主动刷新。观察 batch 自己安排的任务。
                expect("AB", replies.readLine());
                System.out.println("[对端] 实际等待 " + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) + " ms");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextEncoder("batch", new Batch())//
                .config(pip);
    }

    private static final class Batch implements ProtoHandler<String, String> {
        private final StringBuilder pending = new StringBuilder();

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            if (source.hasMore()) {
                if (this.pending.isEmpty()) {
                    // 定时任务执行时，原来的节点回调已结束，先记住从哪里开始刷新。
                    String node = context.getStackName();
                    context.schedule(() -> {
                        System.out.println("[定时任务] 刷新 " + node);
                        context.flush(node);
                    }, 200, TimeUnit.MILLISECONDS);
                }

                while (source.hasMore()) {
                    this.pending.append(source.takeMessage());
                    System.out.println("[batch] 暂存 " + this.pending);
                }
            } else if (!this.pending.isEmpty() && target.offerMessage(this.pending + "\n")) {
                System.out.println("[batch] 交给 text 编码 " + this.pending);
                this.pending.setLength(0);
            }
            return ProtoStatus.Next;
        }
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[对端] 收到 " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
