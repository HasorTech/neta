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
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一通道收到四个数字，订阅条件只让偶数进入回调。
 *
 * <pre>{@code
 * lines -> 1 2 3 4 -> even -> 2 4
 * }</pre>
 */
public class FilterSubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var even = new LinkedBlockingQueue<String>();
                channel.subscribe(payload -> {
                    if (payload.isInbound() && payload.getData() instanceof String line) {
                        System.out.println("[过滤前] " + line);
                        return Integer.parseInt(line) % 2 == 0;
                    }
                    return false;
                }, payload -> {
                    even.offer((String) payload.getData());
                });

                peer.getOutputStream().write("1\n2\n3\n4\n".getBytes(StandardCharsets.UTF_8));
                expect("2", even.poll(5, TimeUnit.SECONDS));
                expect("4", even.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    private static ProtoInitializer textLines() {
        return ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .build();
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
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