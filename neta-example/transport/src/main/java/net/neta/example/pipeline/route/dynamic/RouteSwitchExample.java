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
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 连接从 before 分支开始。收到 UPGRADE 后主动切换，后续消息进入 after。
 *
 * <pre>{@code
 * TCP -> lines -> text -> route
 *
 * UPGRADE -> before -> ready -> switchRoute("after")
 * hello   -> after  -> "after <- hello"
 * }</pre>
 */
public class RouteSwitchExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, "UPGRADE", "ready");
            exchange(peer, replies, "hello", "after <- hello");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextRouteAsStatic("route", "before", routes -> {
                    ProtoRoutingControl control = routes.control();
                    routes.branch("before", b -> {
                        b.nextDecoder("upgrade", (context, source, target) -> {
                            if (StringUtils.equals("UPGRADE", source.takeMessage())) {
                                context.sendData("ready\n");
                                control.switchRoute("after");
                            }
                            return ProtoStatus.Stop;
                        });
                    }).branch("after", b -> {
                        b.nextDecoder("reply", (context, source, target) -> {
                            while (source.hasMore()) {
                                context.sendData("after <- " + source.takeMessage() + "\n");
                            }
                            return ProtoStatus.Next;
                        });
                    });
                });
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("sent " + message + ", expected " + expected + ", received " + reply);
        }
        System.out.println(message.replace("\n", ", ") + " -> " + reply);
    }
}
