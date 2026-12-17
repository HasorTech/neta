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
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一条管线中 count 节点累计行数，reply 节点按类型取回同一个计数器。
 *
 * <pre>{@code
 * one -> count -> reply -> 1
 * two -> count -> reply -> 2
 * }</pre>
 */
public class ContextExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "one", "1");
            exchange(peer, replies, "two", "2");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.context(Counter.class, new Counter());
            pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .<String>nextDecoder("count", (context, source, target) -> {
                        while (source.hasMore() && target.hasSlot()) {
                            int value = ++context.context(Counter.class).value;
                            System.out.println(source.takeMessage() + " 行号=" + value);
                            target.offerMessage(Integer.toString(value));
                        }
                        return ProtoStatus.Next;
                    }).nextDecoder("reply", (context, source, target) -> {
                        while (source.hasMore()) {
                            String line = source.takeMessage();
                            Counter counter = context.context(Counter.class);
                            System.out.println("当前累计=" + counter.value);
                            context.sendData(line + "\n");
                        }
                        return ProtoStatus.Next;
                    });
        };
    }

    private static final class Counter {
        private int value;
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
