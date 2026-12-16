/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.queue;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 管线内部用 offerMessage 批量投递。只剩一个空位时，C、D 一起投递失败，单独投递 C 仍能成功。
 *
 * <pre>{@code
 * [_, _, _] -> offer(A, B) -> true  -> [A, B, _]
 * [A, B, _] -> offer(C, D) -> false -> [A, B, _]
 * [A, B, _] -> offer(C)    -> true  -> [A, B, C]
 * }</pre>
 */
public class BatchOfferExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("A B C D\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "A");
            expect(replies, "B");
            expect(replies, "C");
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(3);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("batch", (context, source, target) -> {
                    if (source.hasMore()) {
                        String[] items = StringUtils.split(source.takeMessage());
                        offer(target, List.of(items[0], items[1]));

                        // 整批被拒后，只重试 C，D 留给调用方处理。
                        if (!offer(target, List.of(items[2], items[3]))) {
                            offer(target, List.of(items[2]));
                        }
                    }
                    return ProtoStatus.Next;
                })//
                .nextDecoder("reply", limit, (context, source, target) -> {
                    if (source.hasMore()) {
                        System.out.println("[消费端] 实际入队 " + source.peekMessage(-1));
                    }
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                })//
                .config(pip);
    }

    private static boolean offer(ProtoSndQueue<String> target, List<String> batch) {
        int before = target.slotSize();
        boolean accepted = target.offerMessage(batch);
        System.out.printf("投递 %-6s  返回 %-5s  空位 %d -> %d%n", batch, accepted, before, target.slotSize());
        return accepted;
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
