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
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 仅在 A 上订阅。B 的消息也进入了管理器，但不会触发 A 的回调。
 *
 * <pre>{@code
 * B -> B1 -> manager
 * A -> A1 -> manager + A.subscribe
 * }</pre>
 */
public class ChannelSubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel a = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            NetChannel b = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket first = server.accept(); Socket second = server.accept()) {
                var selected = new LinkedBlockingQueue<String>();
                var all = new LinkedBlockingQueue<String>();
                a.subscribe(PlayLoad::isInbound, payload -> {
                    selected.offer((String) payload.getData());
                });
                neta.subscribe(PlayLoad::isInbound, payload -> {
                    all.offer((String) payload.getData());
                });

                System.out.printf("A = channel %d，B = channel %d%n", a.getChannelId(), b.getChannelId());
                second.getOutputStream().write("B1\n".getBytes(StandardCharsets.UTF_8));
                expect("管理器", "B1", all.poll(5, TimeUnit.SECONDS));
                first.getOutputStream().write("A1\n".getBytes(StandardCharsets.UTF_8));
                expect("管理器", "A1", all.poll(5, TimeUnit.SECONDS));
                expect("通道 A", "A1", selected.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    private static ProtoInitializer textLines() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8));
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }

    private static void expect(String receiver, String expected, String actual) throws IOException {
        System.out.println("[" + receiver + "] 收到 " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}