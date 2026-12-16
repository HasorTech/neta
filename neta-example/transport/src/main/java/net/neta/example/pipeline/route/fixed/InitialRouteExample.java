/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.route.fixed;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 连接激活时直接进入 A。客户端先收到 A 的欢迎消息，再发送第一行数据。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * connect -> A.onActive -> Welcome A
 * hello   -> A          -> A:hello
 * world   -> A          -> A:world
 * }</pre>
 */
public class InitialRouteExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            expect(replies, "Welcome A");

            peer.getOutputStream().write("hello\nworld\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "A:hello");
            expect(replies, "A:world");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", "A", routes -> {
                    routes.branch("A", b -> {
                        b.nextDecoder("reply", new Welcome("A"));
                    }).branch("B", b -> {
                        b.nextDecoder("reply", new Welcome("B"));
                    });
                }).config(pip);
    }

    private record Welcome(String name) implements ProtoHandler<String, String> {

        @Override
        public void onActive(ProtoContext context) {
            context.sendData("Welcome " + this.name + "\n");
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> source, ProtoSndQueue<String> target) {
            while (source.hasMore()) {
                context.sendData(this.name + ":" + source.takeMessage() + "\n");
            }
            return ProtoStatus.Next;
        }
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println(reply);
    }
}
