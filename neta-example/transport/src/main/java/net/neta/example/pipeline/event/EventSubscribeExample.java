/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.event;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 应用用 subscribeEvent 订阅字符串事件。A 收到 ping 后发布 local 和 public，两个事件都符合订阅条件。
 * B 的 onEvent 决定事件能否继续到达管线末尾。实线是原消息，虚线是事件。
 *
 * <pre>{@code
 * 网络消息  ping    A ----> B ----> C
 * 本地事件  local   A ....> B
 * 本地事件  public  A ....> B ....> C ....> subscribeEvent
 * }</pre>
 *
 * local 在 B 被拦截（返回 false）。public 被放行（返回 true），管线外的订阅者只收到 public。
 */
public class EventSubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            // 两个事件都是 String，订阅条件相同。只有传播到管线末端的事件才会进入订阅队列。
            var received = new CopyOnWriteArrayList<String>();
            var delivered = new CompletableFuture<Void>();
            neta.subscribeEvent(payload -> {
                return payload.getEvent().getEventType() == String.class;
            }, payload -> {
                String signal = (String) payload.getEvent().getData();
                received.add(signal);
                delivered.complete(null);
                System.out.println("[管线外订阅者] 收到 " + signal);
            });

            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "echo:ping");

            // 回显写入和订阅是独立的完成点。
            delivered.get(5, TimeUnit.SECONDS);
            if (!received.equals(List.of("public"))) {
                throw new IOException("订阅者实际收到 " + received);
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("A", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String message = source.takeMessage();
                        System.out.printf("[A 入站] onMessage(%s)%n", message);
                        System.out.println("[A 入站] fireEvent(local)");
                        context.fireEvent(String.class, "local");
                        System.out.println("[A 入站] fireEvent(public)");
                        context.fireEvent(String.class, "public");
                        target.offerMessage(message);
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("B", new Filter())//
                .nextDecoder("C", new Reply());
    }

    private static final class Filter implements ProtoHandler<String, String> {
        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal) {
                boolean forward = !StringUtils.equals(signal, "local");
                System.out.printf("[B 入站] onEvent(%s) 返回 %s%n", signal, forward);
                return forward;
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore() && target.hasSlot()) {
                String message = source.takeMessage();
                System.out.printf("[B 入站] onMessage(%s)%n", message);
                target.offerMessage(message);
            }
            return ProtoStatus.Next;
        }
    }

    private static final class Reply implements ProtoHandler<String, String> {
        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal) {
                System.out.printf("[C 入站] onEvent(%s) 返回 true%n", signal);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                String message = source.takeMessage();
                System.out.printf("[C 入站] onMessage(%s)%n", message);
                context.sendData("echo:" + message + "\n");
            }
            return ProtoStatus.Next;
        }
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
