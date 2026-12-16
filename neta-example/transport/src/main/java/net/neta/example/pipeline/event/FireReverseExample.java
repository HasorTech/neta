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
 * B 调用 {@code fireEventReverse}，沿当前消息的反方向发布事件。
 * 图中只看 A、B、C。实线是原消息，虚线是 B 另发的同名事件，箭头指向接收方。
 *
 * <pre>{@code
 * 入站消息  ping       A ----> B ----> C
 * 本地事件  ping       A <.... B
 *
 * 出站消息  echo:ping  A <---- B <---- C
 * 本地事件  echo:ping          B ....> C
 * }</pre>
 *
 * B 收到 ping 时，A.onEvent 被调用。B 发出 echo:ping 时，C.onEvent 被调用。
 * 事件处理完后，B 继续转发原消息。
 */
public class FireReverseExample {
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
        return pip -> {
            // 每条连接独立记录各节点实际收到的事件。
            var listener = new Listener();
            ProtoHelper.standard()//
                    .nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextDuplex("A", listener)//
                    .<String, String>nextDuplex("B", (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                        var source = receive ? rcvUp : sndUp;
                        var target = receive ? rcvDown : sndDown;
                        while (source.hasMore() && target.hasSlot()) {
                            String message = source.takeMessage();
                            String label = message.stripTrailing();
                            String direction = receive ? "入站" : "出站";
                            System.out.printf("[B %s] onMessage(%s)%n", direction, label);
                            System.out.printf("[B %s] fireEventReverse(%s)%n", direction, label);
                            context.fireEventReverse(String.class, label);
                            listener.check(receive ? "A 出站" : "C 入站", label);

                            // 事件和消息分别传播，原消息继续沿原方向转发。
                            target.offerMessage(message);
                        }
                        return ProtoStatus.Next;
                    })//
                    .nextDuplex("C", listener)//
                    .nextDecoder("reply", (context, source, target) -> {
                        while (source.hasMore()) {
                            String reply = "echo:" + source.takeMessage();
                            System.out.println("[reply] sendData(" + reply + ")");
                            context.sendData(reply + "\n");
                        }
                        return ProtoStatus.Next;
                    }).config(pip);
        };
    }

    private static final class Listener implements ProtoDuplex<String, String, String, String> {
        private final List<String> received = new ArrayList<>();

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean receive) {
            if (event.getData() instanceof String message) {
                String direction = receive ? "入站" : "出站";
                this.received.add(context.getStackName() + " " + direction + " " + message);
                System.out.printf("[%s %s] onEvent(%s)%n", context.getStackName(), direction, message);
            }
            return true;
        }

        // 事件同步传播，发布返回时即可检查接收节点、方向和内容。
        private void check(String expected, String label) throws IOException {
            if (!this.received.equals(List.of(expected + " " + label))) {
                throw new IOException("预期 " + expected + " " + label + "，实际收到 " + this.received);
            }
            this.received.clear();
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
            var source = receive ? rcvUp : sndUp;
            var target = receive ? rcvDown : sndDown;
            while (source.hasMore() && target.hasSlot()) {
                String message = source.takeMessage();
                System.out.printf("[%s %s] onMessage(%s)%n", context.getStackName(), receive ? "入站" : "出站", message.stripTrailing());
                target.offerMessage(message);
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
