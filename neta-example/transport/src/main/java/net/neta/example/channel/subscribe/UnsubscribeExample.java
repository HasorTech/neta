/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.subscribe;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 收到第一条后取消临时订阅。常驻订阅继续接收第二条，连接本身保持可用。
 *
 * <pre>{@code
 * one -> permanent + temporary
 *        temporary.unSubscribe()
 * two -> permanent
 * }</pre>
 */
public class UnsubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var permanent = new LinkedBlockingQueue<String>();
                var temporary = new LinkedBlockingQueue<String>();
                channel.subscribe(PlayLoad::isInbound, payload -> {
                    permanent.offer((String) payload.getData());
                });
                SubscribeHolder holder = channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                    temporary.offer((String) payload.getData());
                });

                peer.getOutputStream().write("one\n".getBytes(StandardCharsets.UTF_8));
                expect("常驻订阅", "one", permanent.poll(5, TimeUnit.SECONDS));
                expect("临时订阅", "one", temporary.poll(5, TimeUnit.SECONDS));

                holder.unSubscribe();
                System.out.println("已取消临时订阅");
                peer.getOutputStream().write("two\n".getBytes(StandardCharsets.UTF_8));
                expect("常驻订阅", "two", permanent.poll(5, TimeUnit.SECONDS));
                if (!temporary.isEmpty()) {
                    throw new IOException("取消后仍收到 " + temporary);
                }
            }
        }
    }

    private static ProtoInitializer textLines() {
        return ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .build();
    }

    private static void expect(String receiver, String expected, String actual) throws IOException {
        System.out.println("[" + receiver + "] 收到 " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}