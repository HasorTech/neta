/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.lifecycle;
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
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 比较 A、B、C 三个节点的回调顺序。出站数据逆序流动，关闭回调仍按装配顺序执行。
 *
 * <pre>{@code
 * onInit    A -> B -> C
 * onActive  A -> B -> C
 * RCV       A -> B -> C -> reply
 * SND       A <- B <- C <- reply
 * onClose   A -> B -> C
 * }</pre>
 */
public class LifecycleOrderExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:ping");

                peer.shutdownOutput();
                channel.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDuplex("A", new Trace())//
                .nextDuplex("B", new Trace())//
                .nextDuplex("C", new Trace())//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData("echo:" + source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                }).config(pip);
    }

    private static final class Trace implements ProtoDuplex<String, String, String, String> {
        private String name;

        @Override
        public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
            this.name = name;
            System.out.println("onInit    " + this.name);
        }

        @Override
        public void onActive(ProtoContext context) {
            System.out.println("onActive  " + this.name);
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
            var source = receive ? rcvUp : sndUp;
            var target = receive ? rcvDown : sndDown;
            while (source.hasMore() && target.hasSlot()) {
                String line = source.takeMessage();
                System.out.printf("%s      %s  %s%n", receive ? "入站" : "出站", this.name, line.stripTrailing());
                target.offerMessage(line);
            }
            return ProtoStatus.Next;
        }

        @Override
        public void onClose(ProtoContext context) {
            System.out.println("onClose   " + this.name);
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