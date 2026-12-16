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
 * 首行选择运算方式。前置节点发出事件，路由器据此选定分支，后续数字沿用它。
 *
 * <pre>{@code
 * TCP -> lines -> text -> command -> route
 *
 * TCP 1 -> DOUBLE event -> 3, 4 -> 6, 8
 * TCP 2 -> TRIPLE event -> 3, 4 -> 9, 12
 * }</pre>
 */
public class EventRouteExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            // 同一个监听端口，每条连接各由自己的首个运算事件选路。
            calculate(listener, "DOUBLE", "6", "8");
            calculate(listener, "TRIPLE", "9", "12");
        }
    }

    private static void calculate(NetListen listener, String operation, String first, String second) throws IOException {
        try (Socket peer = new Socket()) {
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            exchange(peer, replies, operation, "ready");
            exchange(peer, replies, "3", first);
            exchange(peer, replies, "4", second);
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("command", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        if (StringUtils.equals("DOUBLE", line) || StringUtils.equals("TRIPLE", line)) {
                            // 选路命令只作为事件传递，计算分支只收到数字。
                            context.fireEventRcv(String.class, line);
                            context.sendData("ready\n");
                        } else {
                            target.offerMessage(line);
                        }
                    }
                    return ProtoStatus.Next;
                }).nextRouteByEvent("route", (context, event, isRcv) -> {
                    if (isRcv && event.getData() instanceof String operation) {
                        return operation;
                    } else {
                        return null;
                    }
                }, routes -> {
                    routes.branch("DOUBLE", b -> {
                        b.nextDecoder("double", multiply(2));
                    }).branch("TRIPLE", b -> {
                        b.nextDecoder("triple", multiply(3));
                    });
                }).config(pip);
    }

    private static ProtoHandler<String, String> multiply(int factor) {
        return (context, source, target) -> {
            while (source.hasMore()) {
                int value = Integer.parseInt(source.takeMessage());
                context.sendData(value * factor + "\n");
            }
            return ProtoStatus.Next;
        };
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
