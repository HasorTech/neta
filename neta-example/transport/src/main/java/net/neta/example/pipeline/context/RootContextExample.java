/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.context;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * A、B 按键分区，两个分区都通过 rootContext 更新同一条连接上的总数。
 *
 * <pre>{@code
 * A:1 -> A -> root -> 1
 * B:1 -> B -> root -> 2
 * A:1 -> A -> root -> 3
 * }</pre>
 */
public class RootContextExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "A:1", "1");
            exchange(peer, replies, "B:1", "2");
            exchange(peer, replies, "A:1", "3");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.context(Integer.class, 0);
            ProtoHelper.standard()//
                    .nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextPartition("partition", (context, kind, data) -> {
                        // 冒号前的字母决定分区，冒号后的数字加入全局总数。
                        if (data instanceof String line) {
                            return PartitionKey.newKey(StringUtils.substringBefore(line, ":"));
                        }
                        return null;
                    }, p -> {
                        ProtoHandler<String, String> sum = (context, source, target) -> {
                            while (source.hasMore() && target.hasSlot()) {
                                String value = StringUtils.substringAfter(source.takeMessage(), ":");
                                int total = context.rootContext(Integer.class) + Integer.parseInt(value);
                                context.rootContext(Integer.class, total);
                                target.offerMessage(Integer.toString(total));
                            }
                            return ProtoStatus.Next;
                        };
                        p.byInitializer(branch -> branch.addLastDecoder("sum", sum));
                    }).nextDecoder("reply", (context, source, target) -> {
                        while (source.hasMore()) {
                            context.sendData(source.takeMessage() + "\n");
                        }
                        return ProtoStatus.Next;
                    }).config(pip);
        };
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        System.out.println(message + " -> " + reply);
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
    }
}
