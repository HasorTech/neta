/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.context;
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
 * 父管线保存 gray。A 分支覆盖为 red，B 仍读取 gray。移除 A 的覆盖后，读取恢复到父级。
 *
 * <pre>{@code
 * A:set   -> A [red] -> red
 * B:get   -> B [   ] -> gray
 * A:clear -> A [   ] -> gray
 * }</pre>
 */
public class ContextIsolationExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "A:set", "red");
            exchange(peer, replies, "B:get", "gray");
            exchange(peer, replies, "A:clear", "gray");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            pip.context(String.class, "gray");
            ProtoHelper.standard()//
                    .nextDecoder("lines", new LineBasedFrameHandler(128))//
                    .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                    .nextRouteAsRealtime("route", (context, incoming, outgoing) -> {
                        String line = incoming.peekMessage();
                        return line == null ? null : StringUtils.substringBefore(line, ":");
                    }, routes -> {
                        routes.branch("A", branch -> branch.nextDecoder("color", color()));
                        routes.branch("B", branch -> branch.nextDecoder("color", color()));
                    }).config(pip);
        };
    }

    private static ProtoHandler<String, String> color() {
        return (context, source, target) -> {
            while (source.hasMore()) {
                String action = StringUtils.substringAfter(source.takeMessage(), ":");
                if (StringUtils.equalsIgnoreCase(action, "set")) {
                    context.context(String.class, "red");
                } else if (StringUtils.equalsIgnoreCase(action, "clear")) {
                    context.context(String.class, null);
                }
                context.sendData(context.context(String.class) + "\n");
            }
            return ProtoStatus.Next;
        };
    }

    private static void exchange(Socket peer, BufferedReader replies, String message, String expected) throws IOException {
        peer.getOutputStream().write((message + "\n").getBytes(StandardCharsets.UTF_8));
        String reply = replies.readLine();
        System.out.println(message + " -> " + reply);
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
    }
}
