/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.route.dynamic;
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
 * 每次收到消息都按冒号前的键选路，分支依次为 A、B、A。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * A:1 -> select A -> "A <- A:1"
 * B:2 -> select B -> "B <- B:2"
 * A:3 -> select A -> "A <- A:3"
 * }</pre>
 */
public class DynamicRouteExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            // 一次写入三行，验证同一批消息也能分别选路。
            peer.getOutputStream().write("A:1\nB:2\nA:3\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "A <- A:1");
            expect(replies, "B <- B:2");
            expect(replies, "A <- A:3");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsRealtime("route", (context, incoming, outgoing) -> {
                    // 只查看队首消息，留给分支消费。连接激活时还没有数据。
                    String line = incoming.peekMessage();
                    if (line != null && line.indexOf(':') > 0) {
                        String route = StringUtils.substringBefore(line, ":");
                        System.out.println("selected " + route);
                        return route;
                    } else {
                        return null;
                    }
                }, r -> {
                    r.branch("A", b -> {
                        b.nextDecoder("reply", reply("A"));
                    }).branch("B", b -> {
                        b.nextDecoder("reply", reply("B"));
                    });
                }).config(pip);
    }

    private static ProtoHandler<String, String> reply(String route) {
        return (context, source, target) -> {
            while (source.hasMore()) {
                context.sendData(route + " <- " + source.takeMessage() + "\n");
            }
            return ProtoStatus.Next;
        };
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println(reply);
    }
}