/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.connect;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 连接完成回调中发送第一行。主线程扮演对端，检查实际收到的内容。
 *
 * <pre>{@code
 * connectAsync -> onCompleted -> ping -> peer
 * }</pre>
 */
public class AsyncConnectExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            System.out.println("发起异步连接");
            var connection = neta.connectAsync(server.getLocalSocketAddress(), textEncoder(), TcpProvider.newConfig());
            connection.onCompleted(done -> {
                NetChannel channel = done.getResult();
                System.out.println("连接成功 " + channel.getRemoteAddr());
                channel.sendData("ping\n");
            });
            connection.onFailed(done -> System.err.println(done.getCause()));

            try (Socket peer = server.accept()) {
                expect("ping", read(peer));
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard().nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8)).build();
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }

    private static String read(Socket peer) throws IOException {
        peer.setSoTimeout(5000);
        return new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8)).readLine();
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }
}
