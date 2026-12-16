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
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 等两行到齐后，按首行的键选路。两行都留在队列里，按原顺序交给同一分支。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * A:1 -> [A:1]      -> wait     -> waiting
 * A:2 -> [A:1, A:2] -> select A -> "A <- A:1", "A <- A:2"
 * B:3 -> [B:3]      -> reuse A  -> "A <- B:3"
 * }</pre>
 */
public class DeferredRouteExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("A:1\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "waiting");

            peer.getOutputStream().write("A:2\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "A <- A:1");
            expect(replies, "A <- A:2");

            peer.getOutputStream().write("B:3\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "A <- B:3");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", (context, incoming, outgoing) -> {
                    if (!incoming.hasMore()) {
                        return null;
                    }
                    if (incoming.queueSize() < 2) {
                        // 尚未选定分支，直接向上游编码器写入提示，首行仍留在接收队列。
                        outgoing.offerMessage("waiting\n");
                        return null;
                    }

                    return StringUtils.substringBefore(incoming.peekMessage(), ":");
                }, routes -> {
                    routes.branch("A", b -> {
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
