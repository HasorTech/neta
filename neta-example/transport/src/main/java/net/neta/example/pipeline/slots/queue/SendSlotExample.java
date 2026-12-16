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
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 出站时一次提交四条消息。forward 从右向左投递，frame 每次最多容纳两条，取出后为每条消息补换行。
 *
 * <pre>{@code
 * TCP <- text <- frame[2] <- forward
 *
 * A, B <- [A, B] <- [A, B, C, D]
 * C, D <- [C, D] <- [C, D]
 * }</pre>
 */
public class SendSlotExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);

                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                channel.sendData(new String[] { "A", "B", "C", "D" }).get(5, TimeUnit.SECONDS);
                expect(replies, "A");
                expect(replies, "B");
                expect(replies, "C");
                expect(replies, "D");
            }
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setSndSlotSize(2);

        return pip -> ProtoHelper.standard()//
                .nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8))//
                .<String>nextEncoder("frame", limit, (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String item = source.takeMessage();
                        System.out.printf("[出站 frame]   组帧 %s  队内剩余 %-9s  frame 空位 %d%n", item, source.peekMessage(-1), source.getCapacity() - source.queueSize());
                        target.offerMessage(item + "\n");
                    }
                    return ProtoStatus.Next;
                }).<String>nextEncoder("forward", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String item = source.takeMessage();
                        target.offerMessage(item);
                        System.out.printf("[出站 forward] 投递 %s  上游剩余 %-9s  frame 空位 %d%n", item, source.peekMessage(-1), target.slotSize());
                    }
                    if (source.hasMore()) {
                        System.out.println("[出站 forward] frame 已满，保留 " + source.peekMessage(-1));
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
