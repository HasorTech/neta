/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.lifecycle;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;

/**
 * 按行读取 ByteBuf。pass 转给下游释放，drop 由当前节点消费并释放。两条路径都只交出一次所有权。
 *
 * <pre>{@code
 * pass -> filter -> consume -> release
 * drop -> filter -----------> release
 * }</pre>
 */
public class ResourceReleaseExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);
            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

            exchange(peer, replies, "pass", "consumed");
            exchange(peer, replies, "drop", "dropped");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .<ByteBuf>nextDecoder("filter", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        ByteBuf frame = source.peekMessage();
                        String text = frame.getString(0, frame.readableBytes(), StandardCharsets.UTF_8);
                        if (StringUtils.equalsIgnoreCase(text, "drop")) {
                            System.out.println("[filter] release=" + source.takeMessage().release());
                            context.sendData(ByteBuf.wrap("dropped\n".getBytes(StandardCharsets.UTF_8)));
                        } else if (target.offerMessage(frame)) {
                            // 已交给下游，只从来源队列移除引用，不在这里释放。
                            source.takeMessage();
                            System.out.println("[filter] 转交 " + text);
                        } else {
                            break;
                        }
                    }
                    return ProtoStatus.Next;
                }).nextDecoder("consume", (context, source, target) -> {
                    while (source.hasMore()) {
                        System.out.println("[consume] release=" + source.takeMessage().release());
                        context.sendData(ByteBuf.wrap("consumed\n".getBytes(StandardCharsets.UTF_8)));
                    }
                    return ProtoStatus.Next;
                });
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
