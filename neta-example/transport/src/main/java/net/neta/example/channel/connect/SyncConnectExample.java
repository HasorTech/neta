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
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * connectSync 返回后，直接在取得的通道上发送第一行。
 *
 * <pre>{@code
 * connectSync -> channel -> ping -> peer
 * }</pre>
 */
public class SyncConnectExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            System.out.println("发起同步连接");
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textEncoder(), TcpProvider.newConfig());
            System.out.println("连接成功 " + channel.getRemoteAddr());
            channel.sendData("ping\n").get(5, TimeUnit.SECONDS);

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                String line = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8)).readLine();
                System.out.println("[对端] 收到 " + line);
                if (!StringUtils.equals("ping", line)) {
                    throw new IOException("未收到 ping");
                }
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
}
