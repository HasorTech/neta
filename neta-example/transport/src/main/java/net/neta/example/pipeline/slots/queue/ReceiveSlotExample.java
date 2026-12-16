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
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 入站时先把一行拆成四条消息。reply 只能接收两条，forward 保留剩余消息，等空位释放再投递。
 *
 * <pre>{@code
 * TCP -> lines -> text -> split -> forward -> reply[2]
 *
 * [A, B, C, D] -> [A, B] -> echo A, B
 * [C, D]       -> [C, D] -> echo C, D
 * }</pre>
 */
public class ReceiveSlotExample {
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
            expect(replies, "D");
        }
    }

    public static ProtoInitializer initializer() {
        var limit = new ProtoConfig();
        limit.setRcvSlotSize(2);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("split", (context, source, target) -> {
                    if (source.hasMore()) {
                        target.offerMessage(StringUtils.split(source.takeMessage()));
                    }
                    return ProtoStatus.Next;
                }).<String>nextDecoder("forward", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String item = source.takeMessage();
                        target.offerMessage(item);
                        System.out.printf("[入站 forward] 投递 %s  上游剩余 %-9s  reply 空位 %d%n", item, source.peekMessage(-1), target.slotSize());
                    }
                    if (source.hasMore()) {
                        System.out.println("[入站 forward] reply 已满，保留 " + source.peekMessage(-1));
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("reply", limit, (context, source, target) -> {
                    while (source.hasMore()) {
                        String item = source.takeMessage();
                        System.out.printf("[入站 reply]   回显 %s  队内剩余 %-9s  reply 空位 %d%n", item, source.peekMessage(-1), source.getCapacity() - source.queueSize());
                        context.sendData(item + "\n");
                    }
                    return ProtoStatus.Next;
                })//
                .config(pip);
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
