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
 * 管理器注册一次入站订阅，同时接收两个连接解码后的消息。通过来源通道确认消息归属。
 *
 * <pre>{@code
 * A -> A1 --+
 *           +--> manager.subscribe -> A1, B1
 * B -> B1 --+
 * }</pre>
 */
public class ManagerSubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel a = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            NetChannel b = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket first = server.accept(); Socket second = server.accept()) {
                var inbox = new LinkedBlockingQueue<String>();
                neta.subscribe(PlayLoad::isInbound, payload -> {
                    long id = payload.getSource().getChannelId();
                    inbox.offer(id + " -> " + payload.getData());
                });

                first.getOutputStream().write("A1\n".getBytes(StandardCharsets.UTF_8));
                expect(a.getChannelId() + " -> A1", inbox.poll(5, TimeUnit.SECONDS));
                second.getOutputStream().write("B1\n".getBytes(StandardCharsets.UTF_8));
                expect(b.getChannelId() + " -> B1", inbox.poll(5, TimeUnit.SECONDS));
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

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}