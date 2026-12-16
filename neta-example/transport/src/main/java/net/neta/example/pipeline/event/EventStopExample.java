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
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 入站时 A 发布 pass 和 stop，出站时改由 C 发布。B 的 onEvent 对 pass 返回 true，对 stop 返回 false。
 * 实线是原消息，虚线是事件。虚线停在 B，表示另一侧的节点收不到这次事件。
 *
 * <pre>{@code
 * 入站消息  ping       A ----> B ----> C
 * 本地事件  pass       A ....> B ....> C
 * 本地事件  stop       A ....> B
 *
 * 出站消息  echo:ping  A <---- B <---- C
 * 本地事件  pass       A <.... B <.... C
 * 本地事件  stop               B <.... C
 * }</pre>
 *
 * 原消息到达时，入站的 C 和出站的 A 分别核对自己收到的事件。对端仍能收到 echo:ping。
 */
public class EventStopExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "echo:ping");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDuplex("A", new Node())//
                .nextDuplex("B", new Node())//
                .nextDuplex("C", new Node())//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData("echo:" + source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static final class Node implements ProtoDuplex<String, String, String, String> {
        private final List<String> received = new ArrayList<>();

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean receive) {
            if (!(event.getData() instanceof String signal)) {
                return true;
            }

            if (StringUtils.equals(context.getStackName(), "B")) {
                boolean forward = !StringUtils.equals(signal, "stop");
                System.out.printf("[B %s] onEvent(%s) 返回 %s%n", receive ? "入站" : "出站", signal, forward);
                return forward;
            }

            // A、C 记录所有实际到达的字符串事件，不按事件名筛选。
            System.out.printf("[%s %s] onEvent(%s)%n", context.getStackName(), receive ? "入站" : "出站", signal);
            this.received.add(signal);
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) throws Throwable {
            var source = receive ? rcvUp : sndUp;
            var target = receive ? rcvDown : sndDown;
            while (source.hasMore() && target.hasSlot()) {
                String name = context.getStackName();
                String direction = receive ? "入站" : "出站";
                System.out.printf("[%s %s] onMessage(%s)%n", name, direction, source.peekMessage().stripTrailing());

                if (StringUtils.equals(name, receive ? "A" : "C")) {
                    System.out.printf("[%s %s] 依次发布 pass、stop%n", name, direction);
                    context.fireEvent(String.class, "pass");
                    context.fireEvent(String.class, "stop");
                } else if (StringUtils.equals(name, receive ? "C" : "A")) {
                    // 两次 fireEvent 均已返回，原消息才会到达这里。
                    if (!this.received.equals(List.of("pass"))) {
                        throw new IOException(name + " 收到非预期事件列表 " + this.received);
                    }
                    this.received.clear();
                }
                target.offerMessage(source.takeMessage());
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
