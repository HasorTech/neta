/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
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
 * 先把正文写入草稿队列，提交后才交给下游。放弃草稿则释放共享槽位。
 *
 * <pre>{@code
 * keep A -> draft [A] -> push    -> reply A
 * drop B -> draft [B] -> discard -> free slots = 2
 * }</pre>
 */
public class SubQueueExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "keep A", "A");
            exchange(peer, replies, "drop B", "free slots = 2");
        }
    }

    public static ProtoInitializer initializer() {
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(2);

        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("stage", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        var draft = target.subQueue("draft");
                        draft.offerMessage(StringUtils.substringAfter(line, " "));
                        System.out.println("暂存后空位=" + target.slotSize());
                        if (line.startsWith("keep ")) {
                            draft.push();
                            System.out.println("提交后空位=" + target.slotSize());
                        } else {
                            draft.discard();
                            System.out.println("丢弃后空位=" + target.slotSize());
                            context.sendData("free slots = " + target.slotSize() + "\n");
                        }
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("reply", slots, (context, source, target) -> {
                    while (source.hasMore()) {
                        String item = source.takeMessage();
                        System.out.println("[下游] 收到 " + item);
                        context.sendData(item + "\n");
                    }
                    return ProtoStatus.Next;
                })//
                .config(pip);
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
