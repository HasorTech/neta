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
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 上游将一行拆成三条。暂存前两条，比较放回队首和队尾的消费顺序。
 *
 * <pre>{@code
 * A B C -> hold [A B] + main [C] -> head -> A B C
 * A B C -> hold [A B] + main [C] -> tail -> C A B
 * }</pre>
 */
public class DrainQueueExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "head A B C", "ABC");
            exchange(peer, replies, "tail A B C", "CAB");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("split", (context, source, target) -> {
                    while (source.hasMore()) {
                        target.offerMessage(StringUtils.split(source.takeMessage()));
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("order", (context, source, target) -> {
                    while (source.hasMore()) {
                        String mode = source.takeMessage();
                        source.drainToQueue("hold", 2);
                        var hold = source.queueView("hold");
                        System.out.println("暂存=" + hold.peekMessage(-1) + "  主队列=" + source.peekMessage(-1));
                        if (StringUtils.equalsIgnoreCase(mode, "head")) {
                            hold.returnToHead();
                        } else {
                            hold.returnToTail();
                        }
                        context.sendData(String.join("", source.takeMessage(3)) + "\n");
                    }
                    return ProtoStatus.Next;
                });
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
