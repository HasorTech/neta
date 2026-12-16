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
import java.net.ServerSocket;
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
 * 应用先调用 channel.fireEvent 发布本地事件 ready。它从入站起点进入管线，依次触发 A、B、C 的 onEvent。
 * 随后对端通过 TCP 发送 ping，依次触发三个节点的 onMessage。
 *
 * <pre>{@code
 * 本地事件  ready   应用 ....> A ....> B ....> C
 * 网络消息  ping    对端 ----> A ----> B ----> C ----> reply
 * }</pre>
 *
 * 图中省略分帧和文本编解码节点。对端只发送 ping，ready 不经过网络。
 */
public class ChannelEventExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                // 应用直接通知本地管线，对端只发送 ping。
                System.out.println("[应用] channel.fireEvent(ready)");
                channel.fireEvent(String.class, "ready");
                System.out.println("[对端] 发送 ping");
                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:ping");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            // 同一条连接中的 A、B、C 共用监听器，按实际回调顺序记录事件和消息。
            var listener = new Listener();
            ProtoHelper.standard()//
                    .nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextDecoder("A", listener)//
                    .nextDecoder("B", listener)//
                    .nextDecoder("C", listener)//
                    .nextDecoder("reply", (context, source, target) -> {
                        while (source.hasMore()) {
                            listener.check();
                            context.sendData("echo:" + source.takeMessage() + "\n");
                        }
                        return ProtoStatus.Next;
                    }).config(pip);
        };
    }

    private static final class Listener implements ProtoHandler<String, String> {
        private final List<String> received = new ArrayList<>();

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof String signal) {
                this.received.add(context.getStackName() + ".onEvent " + signal);
                System.out.printf("[%s 入站] onEvent(%s)%n", context.getStackName(), signal);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore() && target.hasSlot()) {
                String message = source.takeMessage();
                this.received.add(context.getStackName() + ".onMessage " + message);
                System.out.printf("[%s 入站] onMessage(%s)%n", context.getStackName(), message);
                target.offerMessage(message);
            }
            return ProtoStatus.Next;
        }

        private void check() throws IOException {
            var expected = List.of("A.onEvent ready", "B.onEvent ready", "C.onEvent ready", //
                    "A.onMessage ping", "B.onMessage ping", "C.onMessage ping");
            if (!this.received.equals(expected)) {
                throw new IOException("回调顺序异常 " + this.received);
            }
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
